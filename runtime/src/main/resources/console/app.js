'use strict';
const messages={
zh:{workspace:'工作空间',tasks:'同步任务',adapters:'连接器能力',localControl:'本机控制节点',previewScope:'当前：MySQL → Gauss / PostgreSQL',subtitle:'管理数据流、查看进度，并从故障处继续。',logout:'退出',newTask:'+ 新建任务',totalTasks:'全部任务',running:'运行中的 Worker',attention:'需要关注',pendingTransactions:'待应用事务',pipelines:'数据流',refresh:'每 3 秒更新',footer:'独立任务 · 持久断点 · 故障恢复',loginTitle:'连接你的工作空间',loginHelp:'输入访问令牌以建立短期安全会话，刷新页面可继续使用。',accessToken:'访问令牌',connect:'连接',createTitle:'创建同步任务',sourceHelp:'配置一个 MySQL 逻辑源。主备候选地址等高级配置可通过独立 YAML 文件加载。',taskId:'任务标识',sourceCluster:'逻辑源集群标识',sourceHost:'MySQL 地址',port:'端口',sourceDatabase:'源 database',replicationId:'复制客户端 serverId',username:'用户名',password:'密码',sourceRequirements:'需要 GTID、ROW/FULL 日志及受支持的有主键 InnoDB 表。新对象支持正在开发中。',targetHelp:'请选择 openGauss / GaussDB 或原生 PostgreSQL。已实测 openGauss 7 和 PostgreSQL 17；其他版本须先验收。',targetSchema:'目标业务 schema',metadataSchema:'管理 schema',passwordHelp:'支持 ${ENV_NAME} 密码引用；任务配置保存在服务端私有文件中。页面不会返回已存密码。',planHelp:'创建后先执行检查，再启动同步。只有启动才会创建缺失表和写入数据。',currentLimit:'当前每份任务为一个 database → 一个 Gauss / PostgreSQL 目标。已有目标首次要求为空；本次不会清空已有数据。',previous:'上一步',next:'下一步',saveTask:'保存任务',step0:'01 · 源库',step1:'02 · 数据库目标',targetType:'目标产品',step2:'03 · 检查计划',adapterHelp:'可用状态反映实际实现与验证。规划中的连接器不能作为当前可运行适配器。',emptyTitle:'让第一条数据流开始流动',emptyHelp:'连接 MySQL 与目标库，先检查，再开始迁移。',selectTask:'选择一个任务查看运行状态',start:'启动 / 重试',stop:'停止本机 Worker',pause:'暂停共享任务',resume:'修复后恢复',check:'检查连接与对象',phase:'同步阶段',sharedState:'共享运行状态',worker:'本机 Worker',copied:'已复制行数',table:'表',snapshot:'全量状态',complete:'完成',pending:'处理中',observed:'上次成功读取',history:'操作记录',position:'源断点与故障详情',scope:'停止只影响本机执行进程。暂停会写入同步日志，恢复后从原位点继续。',uninitialized:'任务尚未初始化。可以先检查，再启动。',stale:'当前状态读取失败；以下可能是上次成功读取的结果。',invalid:'未加载的配置文件',created:'任务已保存。建议先检查，然后启动。',accepted:'操作已接收，可在操作记录中查看执行结果。',UNAUTHORIZED:'令牌不正确或已失效。',REVISION_CHANGED:'任务刚被其他操作更新，请刷新后重试。',OPERATION_PENDING:'该任务还有正在执行的操作。',DESTINATION_OVERLAP:'目标业务 schema 与其他任务重叠，请使用独立 schema。',REPLICATION_SERVER_ID_COLLISION:'同一源上的任务必须使用不同的复制客户端 serverId。',TASK_EXISTS:'任务标识已经存在。',CONFIG_FILE_EXISTS:'同名配置文件已存在。',TASK_PAUSED_USE_RESUME:'任务已暂停。请修复原因后选择“修复后恢复”。',ERROR_GENERATION_CHANGED:'故障已经变化，旧恢复请求未执行。请检查最新错误。',CONFIG_INVALID:'配置格式或字段无效，请检查配置。',REQUEST_INVALID:'请求字段无效。',NOT_INITIALIZED:'尚未初始化',SHARED_PAUSED:'共享任务已暂停',LOCAL_PAUSED_NOT_INITIALIZED:'仅暂停本机：共享任务尚未初始化',LOCAL_STOPPED:'本机 Worker 已停止',RESUME_REQUESTED:'已允许恢复原失败事务',START_REQUESTED:'已保存启动意图',SQL:'数据库操作未完成，请检查连接、权限及错误码。',UNKNOWN:'操作未完成，请查看错误码与部署日志。'},
en:{workspace:'WORKSPACE',tasks:'Pipelines',adapters:'Adapter capabilities',localControl:'Local control node',previewScope:'Current: MySQL → Gauss / PostgreSQL',subtitle:'Move data, follow progress, and recover from interruptions.',logout:'Sign out',newTask:'+ New pipeline',totalTasks:'Total pipelines',running:'Running workers',attention:'Needs attention',pendingTransactions:'Pending transactions',pipelines:'Your pipelines',refresh:'UPDATES EVERY 3s',footer:'Isolated tasks · Durable checkpoints · Recovery',loginTitle:'Connect your workspace',loginHelp:'Enter an access token to establish a short-lived session that survives page reload.',accessToken:'Access token',connect:'Connect',createTitle:'Create a pipeline',sourceHelp:'Configure one logical MySQL source. Load independent YAML files for advanced topology settings.',taskId:'Task ID',sourceCluster:'Logical source cluster ID',sourceHost:'MySQL host',port:'Port',sourceDatabase:'Source database',replicationId:'Replication client serverId',username:'Username',password:'Password',sourceRequirements:'Requires GTID, ROW/FULL logging, and supported InnoDB tables with primary keys. New object support is in development.',targetHelp:'Select openGauss / GaussDB or native PostgreSQL. Tested on openGauss 7 and PostgreSQL 17; validate other versions first.',targetSchema:'Business schema',metadataSchema:'Metadata schema',passwordHelp:'${ENV_NAME} password references are supported. Configurations use private server files; stored passwords are never returned.',planHelp:'Check the configuration before starting. Only start creates missing tables and writes data.',currentLimit:'Currently one database → one Gauss / PostgreSQL target per task. Initial target tables must be empty; existing data is never cleared.',previous:'Back',next:'Continue',saveTask:'Save pipeline',step0:'01 · Source',step1:'02 · Database target',targetType:'Target product',step2:'03 · Review plan',adapterHelp:'Availability reflects actual implementation and validation. Planned adapters cannot be used yet.',emptyTitle:'Start your first data flow',emptyHelp:'Connect MySQL and your target, check the plan, then start.',selectTask:'Select a pipeline to inspect its progress',start:'Start / retry',stop:'Stop local worker',pause:'Pause shared task',resume:'Resume after repair',check:'Check connections & objects',phase:'Replication phase',sharedState:'Shared run state',worker:'Local worker',copied:'Copied rows',table:'Table',snapshot:'Snapshot',complete:'Complete',pending:'In progress',observed:'Last successful read',history:'Operations',position:'Source position & error details',scope:'Stop affects the local worker. Pause records the task state in the journal so it resumes from the original checkpoint.',uninitialized:'Not initialized yet. Check connections, then start.',stale:'Status read failed; displayed data may be from the last successful read.',invalid:'Configurations not loaded',created:'Pipeline saved. Check it before starting.',accepted:'Operation accepted. Follow its result in operation history.',UNAUTHORIZED:'The token is incorrect or expired.',REVISION_CHANGED:'The task changed. Refresh and retry.',OPERATION_PENDING:'Another operation is pending.',DESTINATION_OVERLAP:'Business schemas overlap another task. Use an independent schema.',REPLICATION_SERVER_ID_COLLISION:'Tasks on the same source need distinct replication client serverIds.',TASK_EXISTS:'Task ID already exists.',CONFIG_FILE_EXISTS:'A configuration file already uses this name.',TASK_PAUSED_USE_RESUME:'The task is paused. Repair it and choose Resume after repair.',ERROR_GENERATION_CHANGED:'A newer failure exists. The old resume request was rejected.',CONFIG_INVALID:'Invalid configuration or fields.',REQUEST_INVALID:'Invalid request fields.',NOT_INITIALIZED:'Not initialized',SHARED_PAUSED:'Shared task paused',LOCAL_PAUSED_NOT_INITIALIZED:'Local pause only: shared task is not initialized',LOCAL_STOPPED:'Local worker stopped',RESUME_REQUESTED:'Original failed transaction may resume',START_REQUESTED:'Start intent saved',SQL:'Database operation failed. Check connection, privileges, and error codes.',UNKNOWN:'Operation failed. Inspect the error code and deployment logs.'}
};
Object.assign(messages.zh,{OK:'检查通过',RUNNING:'运行中',STOPPED:'已停止',PAUSED:'已暂停',READY:'等待执行',PENDING:'进行中',SUCCEEDED:'成功',FAILED:'失败',SNAPSHOT:'全量同步',CATCHUP:'增量追平',STREAMING:'持续增量',RETRYING:'正在重试',WAITING_SOURCE:'等待源恢复',CRASH_LOOP:'反复退出',BACKOFF:'等待重启',QUEUED:'等待调度',AVAILABLE:'可用',VERIFIED:'已验证',PARTIALLY_VERIFIED:'部分验证',EXPERIMENTAL:'实验性',PLANNED:'规划中',SOURCE:'源端',SINK:'目标端',OPERATOR_PAUSED:'操作员已暂停',CONTROL_FAILED:'操作失败，请检查部署日志',STORAGE_ERROR:'持久目录读写失败，请检查磁盘和权限'});
Object.assign(messages.en,{OK:'Check passed',RUNNING:'Running',STOPPED:'Stopped',PAUSED:'Paused',READY:'Ready',PENDING:'Pending',SUCCEEDED:'Succeeded',FAILED:'Failed',SNAPSHOT:'Snapshot',CATCHUP:'Catch-up',STREAMING:'Streaming',RETRYING:'Retrying',WAITING_SOURCE:'Waiting for source',CRASH_LOOP:'Crash loop',BACKOFF:'Restart backoff',QUEUED:'Awaiting scheduling',AVAILABLE:'Available',VERIFIED:'Verified',PARTIALLY_VERIFIED:'Partially verified',EXPERIMENTAL:'Experimental',PLANNED:'Planned',SOURCE:'Source',SINK:'Target',OPERATOR_PAUSED:'Paused by operator',CONTROL_FAILED:'Operation failed; inspect deployment logs',STORAGE_ERROR:'Cannot write persistent storage; check disk and permissions'});
Object.assign(messages.zh,{mysqlHistoricalStart:'历史 MySQL GTID（可选）',
 mysqlHistoricalHint:'用于 MySQL 8.4 的单实例或单主组复制。所有目标须为仅增量消息。留空则自动选择当前起点。',
 mysqlTopology:'MySQL 拓扑',mysqlAutomaticTopology:'自动识别',mysqlGroupTopology:'单主组复制',
 mysqlGroupNodes:'候选节点',mysqlGroupNodesHint:'每行一个地址和端口。请至少填写两个可直连的节点，例如 mysql-a:3306。使用下方的任务账号连接这些节点。',
 mysqlGroupNodesInvalid:'请填写至少两个不同的节点地址和端口。',
 MYSQL_HISTORICAL_GROUP_GTID_SET_INVALID:'请输入完整的 GTID 集。用逗号分隔不同标识的区间，例如 UUID:1-120。',
 MYSQL_HISTORICAL_GROUP_BOUNDARY_UNVERIFIED:'当前主库日志无法证明这个切点。请选择能在保留日志中核对的更新位点。',
 MYSQL_HISTORICAL_GTID_CUT_NOT_PREFIX:'指定 GTID 集不是当前主库日志中的连续事务切点。',
 MYSQL_HISTORICAL_GROUP_UNKNOWN:'当前节点未报告有效的组复制标识，请检查候选节点。',
 MYSQL_HISTORICAL_GROUP_CHANGED:'当前主库的组标识与原任务不同，请检查候选节点。',
 MYSQL_HISTORICAL_GROUP_TRANSACTION_UNSUPPORTED:'保留日志中存在当前无法验证的事务类型，请选择更新的已确认位点。',
 MYSQL_HISTORICAL_START_UNSUPPORTED_PROFILE:'历史起点要求 MySQL 8.4，且所有目标均为仅增量消息。',
 MYSQL_HISTORICAL_DDL_REQUIRES_COMPATIBLE_WINDOW:'保留的日志包含 DDL，请选择结构变更后的已确认起点。',
 MYSQL_HISTORICAL_PROOF_TIMEOUT:'扫描历史日志超时，请选择更近的已确认起点。',
 MYSQL_HISTORICAL_PRIMARY_KEY_REQUIRED:'历史重放要求所有同步表都有主键。',
 MYSQL_HISTORICAL_POSITION_NOT_ON_WRITER:'该 GTID 不属于当前写入实例或超出当前已提交位置。',
 MYSQL_HISTORICAL_GTID_PREFIX_REQUIRED:'请输入同一 MySQL 实例从 1 开始的连续 GTID 集，如 UUID:1-120。'});
Object.assign(messages.en,{mysqlHistoricalStart:'Historical MySQL GTID (optional)',
 mysqlHistoricalHint:'For MySQL 8.4 standalone or single-primary Group Replication with changes-only messaging targets. Leave blank to choose the current position.',
 mysqlTopology:'MySQL topology',mysqlAutomaticTopology:'Auto-detect',mysqlGroupTopology:'Single-primary Group Replication',
 mysqlGroupNodes:'Candidate members',mysqlGroupNodesHint:'Enter at least two directly reachable members, one host and port per line, such as mysql-a:3306. The task uses the credentials below for these members.',
 mysqlGroupNodesInvalid:'Enter at least two distinct member addresses with ports.',
 MYSQL_HISTORICAL_GROUP_GTID_SET_INVALID:'Enter the full GTID set. Use commas between identifiers, with intervals such as UUID:1-120.',
 MYSQL_HISTORICAL_GROUP_BOUNDARY_UNVERIFIED:'The current primary log cannot prove this cut. Choose a newer position that can be verified in the retained log.',
 MYSQL_HISTORICAL_GTID_CUT_NOT_PREFIX:'The GTID set is not a contiguous transaction boundary in the current primary log.',
 MYSQL_HISTORICAL_GROUP_UNKNOWN:'The current member has no valid Group Replication identifier. Check the candidate members.',
 MYSQL_HISTORICAL_GROUP_CHANGED:'The current primary belongs to a different group. Check the candidate members.',
 MYSQL_HISTORICAL_GROUP_TRANSACTION_UNSUPPORTED:'The retained log contains a transaction type that cannot be verified. Choose a newer confirmed position.',
 MYSQL_HISTORICAL_START_UNSUPPORTED_PROFILE:'Historical replay requires MySQL 8.4 and changes-only messaging targets.',
 MYSQL_HISTORICAL_DDL_REQUIRES_COMPATIBLE_WINDOW:'Retained logs contain DDL. Choose a confirmed position after the schema change.',
 MYSQL_HISTORICAL_PROOF_TIMEOUT:'Scanning historical logs timed out. Choose a later confirmed position.',
 MYSQL_HISTORICAL_PRIMARY_KEY_REQUIRED:'Historical replay requires a primary key on every synchronized table.',
 MYSQL_HISTORICAL_POSITION_NOT_ON_WRITER:'This GTID does not belong to the current writer or is ahead of its committed position.',
 MYSQL_HISTORICAL_GTID_PREFIX_REQUIRED:'Enter a contiguous GTID set from one MySQL instance, starting at 1, such as UUID:1-120.'});
Object.assign(messages.zh,{syncMode:'同步模式',mode_SNAPSHOT_AND_INCREMENTAL:'全量和增量',mode_SNAPSHOT_ONLY:'仅全量',mode_INCREMENTAL_ONLY:'仅增量',targetStartPosition:'增量起点',targetBeforeStart:'起点前已处理的日志序号',
 targetAnalyticalChangesHint:'从已保存的源端起点建立新表，表中只出现起点之后写入或更新的行。',
 clickHouseUseBaseline:'使用已准备的只读备份表',
 clickHouseBaselineDatabase:'ClickHouse 备份数据库',
 clickHouseBaselineTable:'ClickHouse 备份表',
 targetClickHouseBaselineHint:'在表级路由中仅选择一张有主键的源表。核对备份通过后会建立新的查询视图，原表保持原位。',
 clickHouseBaselineIdentifierInvalid:'请输入 ClickHouse 名称。只能使用字母、数字和下划线。',
 CLICKHOUSE_BACKUP_BASELINE_PROFILE_UNSUPPORTED:'在表级路由中勾选仅同步已列出的表，并配置一张源表。',
 targetOceanBaseBaselineHint:'预装目标表，并核对账号可读取目录和锁住业务表。仅增量接入支持 OceanBase MySQL 租户的单观察节点直连配置。',
 targetOracleBaselineHint:'在 Oracle 23 系列 PDB 预装目标表。请给同步账号授予目标表的直接读取权限，并允许检查目录和锁表。',
 targetGbase8sBaselineHint:'请在同一个启用事务日志的 GBase 8s 库内预装有主键的普通表，并允许同步账号读写和锁表。',
 targetDmBaselineHint:'预装达梦 8.1.4.80 单实例的普通表和回执结构。账号需要可读取依赖目录，并在校验时获得写入锁。',
 TARGET_INCREMENTAL_MODE_UNSUPPORTED_PROFILE:'此目标档案暂不支持仅增量。',TARGET_BASELINE_OPENGAUSS_REQUIRED:'请连接 openGauss 才能使用既有表基线核验。',TARGET_BASELINE_SQLSERVER_METADATA_VISIBILITY_REQUIRED:'SQL Server 目标账号需要数据库级 VIEW DEFINITION 权限，以核对影响同步的约束和策略。',SNAPSHOT_DONE:'全量已完成',TARGET_SYNC_MODE_UNSUPPORTED_PROFILE:'当前任务档案需要持续增量，不能使用仅全量。'});
Object.assign(messages.en,{syncMode:'Sync mode',mode_SNAPSHOT_AND_INCREMENTAL:'Snapshot and changes',mode_SNAPSHOT_ONLY:'Snapshot only',mode_INCREMENTAL_ONLY:'Changes only',targetStartPosition:'Start position',targetBeforeStart:'Journal sequence processed before start',
 targetAnalyticalChangesHint:'Create a new table from the saved source cut. It includes rows inserted or updated after that cut.',
 clickHouseUseBaseline:'Use a prepared read-only backup table',
 clickHouseBaselineDatabase:'ClickHouse backup database',
 clickHouseBaselineTable:'ClickHouse backup table',
 targetClickHouseBaselineHint:'Select one source table with a primary key in Table routing. After verification, RivoMesh creates a new query view and retains the original table.',
 clickHouseBaselineIdentifierInvalid:'Enter a ClickHouse name using letters, digits or underscores.',
 CLICKHOUSE_BACKUP_BASELINE_PROFILE_UNSUPPORTED:'Enable the explicit table list in Table routing and configure one source table.',
 targetOceanBaseBaselineHint:'Preload the destination tables and grant catalog and table locking access. Changes-only adoption uses a directly connected single-observer OceanBase MySQL tenant.',
 targetOracleBaselineHint:'Preload the tables in an Oracle 23-series PDB. Grant the task user direct table reads, catalog visibility and table locking access.',
 targetGbase8sBaselineHint:'Preload ordinary keyed tables in the same logged GBase 8s database. Grant the task account read, write and locking access.',
 targetDmBaselineHint:'Preload ordinary tables and receipt metadata on a single Dameng 8.1.4.80 instance. The task account needs catalog reads and a write-excluding table lock.',
 TARGET_INCREMENTAL_MODE_UNSUPPORTED_PROFILE:'This target profile does not support changes only.',TARGET_BASELINE_OPENGAUSS_REQUIRED:'Connect to openGauss to use existing-table baseline verification for this target.',TARGET_BASELINE_SQLSERVER_METADATA_VISIBILITY_REQUIRED:'The SQL Server target account needs database-level VIEW DEFINITION to verify constraints and policies.',SNAPSHOT_DONE:'Snapshot complete',TARGET_SYNC_MODE_UNSUPPORTED_PROFILE:'This task profile requires continuous change capture.'});
messages.zh.close='关闭';messages.en.close='Close';
Object.assign(messages.zh,{
 OCEANBASE_MYSQL_USER_TENANT_REQUIRED:'请连接 OceanBase 的 MySQL 模式业务租户，并核对用户名中使用的租户名。',
 TARGET_BASELINE_OCEANBASE4356_REQUIRED:'已有表接管要求 OceanBase CE 4.3.5.6 的 MySQL 租户。',
 TARGET_BASELINE_OCEANBASE_DIRECT_SESSION_REQUIRED:'请直连单观察节点，并关闭 JDBC 自动重连。',
 TARGET_BASELINE_OCEANBASE_TABLE_LOCK_REQUIRED:'请检查租户的 enable_lock_priority 和账号的 LOCK TABLES 权限。',
 ORACLE_BASELINE_VERSION_UNQUALIFIED:'已有表接管要求 Oracle 23 系列 PDB。',
 ORACLE_BASELINE_ROW_POLICY_UNQUALIFIED:'请核对目标表和 PDB 的行级安全策略。',
 ORACLE_BASELINE_LOCK_GRANT_REQUIRED:'请直接向同步账号授予对应 Oracle 表的 SELECT 权限，再核对锁表权限。',
 ORACLE_BASELINE_CATALOG_GRANTS_REQUIRED:'Oracle 账号需要读取已有表的依赖、约束和行策略目录。',
 ORACLE_BASELINE_TABLE_BUSY:'Oracle 表正在被其他会话使用。写入结束后任务会重试。',
 GBASE8S_BASELINE_TABLE_BUSY:'GBase 8s 的表锁由其他会话持有。事务结束后任务会重试。',
 DM_BASELINE_PROFILE_UNQUALIFIED:'达梦既有表接管使用 8.1.4.80 正常打开的单实例。',
 DM_BASELINE_ROW_POLICY_UNQUALIFIED:'请核对达梦实例和表的行级安全配置。',
 DM_BASELINE_CATALOG_GRANTS_REQUIRED:'请为达梦同步账号授予基线所需的系统目录读取权限。',
 DM_BASELINE_TABLE_BUSY:'达梦目标表正在被写入。其他事务完成后任务会重试。',
 KAFKA_APPEND_RECEIPT_CHANGED:'Kafka 已确认的原生记录发生变化。请恢复原 Topic 的数据并核对回执。'
});
Object.assign(messages.en,{
 OCEANBASE_MYSQL_USER_TENANT_REQUIRED:'Connect to an OceanBase MySQL-mode user tenant and check the tenant in the account name.',
 TARGET_BASELINE_OCEANBASE4356_REQUIRED:'Existing-table adoption requires an OceanBase CE 4.3.5.6 MySQL tenant.',
 TARGET_BASELINE_OCEANBASE_DIRECT_SESSION_REQUIRED:'Connect directly to a single observer and disable JDBC automatic reconnect.',
 TARGET_BASELINE_OCEANBASE_TABLE_LOCK_REQUIRED:'Check enable_lock_priority and the task account’s LOCK TABLES privileges.',
 ORACLE_BASELINE_VERSION_UNQUALIFIED:'Existing-table adoption requires an Oracle 23-series PDB.',
 ORACLE_BASELINE_ROW_POLICY_UNQUALIFIED:'Review the destination table and PDB row policies.',
 ORACLE_BASELINE_LOCK_GRANT_REQUIRED:'Grant direct SELECT on the routed Oracle table and check the task user’s lock privileges.',
 ORACLE_BASELINE_CATALOG_GRANTS_REQUIRED:'Grant catalog reads for Oracle table dependencies, constraints and row policies.',
 ORACLE_BASELINE_TABLE_BUSY:'Another Oracle session holds the table. The task retries after that write ends.',
 GBASE8S_BASELINE_TABLE_BUSY:'Another GBase 8s session holds a lock. The task retries after that transaction ends.',
 DM_BASELINE_PROFILE_UNQUALIFIED:'Existing-table adoption uses a single open Dameng 8.1.4.80 instance.',
 DM_BASELINE_ROW_POLICY_UNQUALIFIED:'Review the Dameng instance and table row-security configuration.',
 DM_BASELINE_CATALOG_GRANTS_REQUIRED:'Grant the Dameng task account reads on the required baseline catalogs.',
 DM_BASELINE_TABLE_BUSY:'Another transaction is writing to the Dameng table. The task retries when that transaction ends.',
 KAFKA_APPEND_RECEIPT_CHANGED:'A confirmed Kafka record changed. Restore the original topic data and review the receipt.'
});
messages.zh.importTask='导入 YAML';messages.en.importTask='Import YAML';messages.zh.tablePreview='当前显示表数（其余表仍正常同步）：';messages.en.tablePreview='Tables shown (other tables continue syncing): ';
Object.assign(messages.zh,{
 nodeScope:'限定节点数',nodes:'节点目录',nodesReload:'刷新目录',nodesNext:'下一页节点',nodesShared:'共享节点目录',nodesLocal:'当前入口',
 nodesVoters:'已提交投票节点',nodesQuorum:'写入所需多数派',nodesTransportTls:'双向 TLS',nodesTransportLocal:'回环网络',
 nodesCertificatesPinned:'已绑定节点证书',nodesHeartbeat:'最近心跳',nodesExpires:'租约到期',nodesEpoch:'注册代次',
 nodesUnknown:'未知',nodesVersion:'版本',nodesRole:'控制器与 Worker',HEALTHY:'心跳有效',STALE:'心跳过期',
 CONTROL_STORE_UNAVAILABLE:'共享控制库不可达，无法确认节点状态。',NODE_REGISTRATION_FENCED:'当前节点注册已被其他进程替代，请检查重复 nodeId。'
});
Object.assign(messages.en,{
 nodeScope:'Granted nodes',nodes:'Node registry',nodesReload:'Refresh registry',nodesNext:'Next nodes',nodesShared:'Shared node registry',nodesLocal:'Current endpoint',
 nodesVoters:'Committed voters',nodesQuorum:'Quorum required for writes',nodesTransportTls:'Mutual TLS',nodesTransportLocal:'Loopback',
 nodesCertificatesPinned:'Pinned peer certificates',nodesHeartbeat:'Last heartbeat',nodesExpires:'Lease expiry',nodesEpoch:'Registration epoch',
 nodesUnknown:'Unknown',nodesVersion:'Version',nodesRole:'Controller and Worker',HEALTHY:'Heartbeat valid',STALE:'Heartbeat expired',
 CONTROL_STORE_UNAVAILABLE:'The shared control store is unavailable; node health cannot be confirmed.',NODE_REGISTRATION_FENCED:'This registration was replaced. Check duplicate nodeId settings.'
});
messages.zh.RATIS_TASK_OWNER_MISMATCH='此任务已归属另一节点或原数据目录。请在原节点使用原数据目录运行。';
messages.en.RATIS_TASK_OWNER_MISMATCH='This task already belongs to another node or its original data directory. Run it on the owner with the original directory.';
messages.zh.JOURNAL_OBJECT_NAMES_MIGRATION_REQUIRED='此任务仍在使用旧版日志对象。停止 Worker，按日志类型完成迁移后再启动。';
messages.en.JOURNAL_OBJECT_NAMES_MIGRATION_REQUIRED='This task uses legacy journal objects. Stop the Worker and migrate its journal before starting.';
messages.zh.JOURNAL_NAMESPACE_MIGRATION_REQUIRED='检测到此任务的已有日志。先核对并在任务配置中填写原日志命名空间。';
messages.en.JOURNAL_NAMESPACE_MIGRATION_REQUIRED='An existing journal was found for this task. Verify and specify its original namespace in the task configuration.';
messages.zh.CLICKHOUSE_RECEIPT_MIGRATION_REQUIRED='检测到旧的 ClickHouse 回执表。停止任务并迁移回执表后再启动。';
messages.en.CLICKHOUSE_RECEIPT_MIGRATION_REQUIRED='A legacy ClickHouse receipt table was found. Stop the task and migrate its receipt table before restarting.';
messages.zh.DORIS_RECEIPT_MIGRATION_REQUIRED='检测到旧的 Doris 回执表。停止任务并迁移回执表后再启动。';
messages.en.DORIS_RECEIPT_MIGRATION_REQUIRED='A legacy Doris receipt table was found. Stop the task and migrate its receipt table before restarting.';
messages.zh.HIVE_RECEIPT_MIGRATION_REQUIRED='检测到旧的 Hive 回执表。停止任务并迁移回执表后再启动。';
messages.en.HIVE_RECEIPT_MIGRATION_REQUIRED='A legacy Hive receipt table was found. Stop the task and migrate its receipt table before restarting.';
messages.zh.POSTGRES_JOURNAL_MIGRATION_NAME_COLLISION='PostgreSQL 日志存在冲突的对象名称。保留原日志，核对旧对象和候选名称。';
messages.en.POSTGRES_JOURNAL_MIGRATION_NAME_COLLISION='PostgreSQL journal object names conflict. Keep the original journal and inspect both names.';
messages.zh.MYSQL_JOURNAL_MIGRATION_NAME_COLLISION='MySQL 日志对象名称冲突。保留原日志并核对两个布局。';
messages.en.MYSQL_JOURNAL_MIGRATION_NAME_COLLISION='MySQL journal object names conflict. Keep the original journal and inspect both layouts.';
messages.zh.POSTGRES_TARGET_MIGRATION_REQUIRED='目标仍在使用旧回执表。停止相关任务并完成回执迁移后再启动。';
messages.en.POSTGRES_TARGET_MIGRATION_REQUIRED='This destination uses legacy receipt tables. Stop the affected tasks and migrate the receipts before restarting.';
messages.zh.POSTGRES_OWNERSHIP_MIGRATION_REQUIRED='业务 Schema 仍在使用旧归属表。停止相关任务并完成归属表迁移。';
messages.en.POSTGRES_OWNERSHIP_MIGRATION_REQUIRED='The business schema uses a legacy ownership table. Stop the affected tasks and migrate that table.';
messages.zh.MYSQL_TARGET_MIGRATION_REQUIRED='MySQL 目标仍使用旧回执或归属表。停止任务并完成目标迁移后再启动。';
messages.en.MYSQL_TARGET_MIGRATION_REQUIRED='The MySQL target uses legacy receipt or ownership tables. Stop the task and migrate the target before restarting.';
messages.zh.SQLSERVER_TARGET_MIGRATION_REQUIRED='SQL Server 目标仍使用旧回执或归属表。停止任务并完成目标迁移后再启动。';
messages.en.SQLSERVER_TARGET_MIGRATION_REQUIRED='The SQL Server target uses legacy receipt or ownership tables. Stop the task and migrate the target before restarting.';
messages.zh.SQLSERVER_CDC_RETENTION_GAP='源库 CDC 的保留起点已超过任务断点。保留日志和目标回执，核对归档或备份。';
messages.en.SQLSERVER_CDC_RETENTION_GAP='SQL Server CDC retention has passed the saved position. Keep the journal and target receipts, and check the available archive or backup.';
Object.assign(messages.zh,{
 targetOpenGaussBaselineHint:'仅增量适用于 openGauss 普通行存表。先装载并核验原基线。',
 targetBaselineHint:'用源端快照核验已有目标表。核验通过后才应用增量，保留已有业务行。',
 targetBaselineAcknowledged:'基线已核验',
 TARGET_BASELINE_TABLE_MISSING:'目标缺少需要核验的表。建立目标表并装载原基线后恢复。',
 TARGET_BASELINE_PRIMARY_KEY_REQUIRED:'参与基线核验的源表需要主键。',
 TARGET_BASELINE_ROW_COUNT_MISMATCH:'目标行数与已保存的源端基线不同。修复目标基线后恢复。',
 TARGET_BASELINE_ROW_MISMATCH:'目标行与已保存的源端基线不同。修复目标基线后恢复。',
 TARGET_BASELINE_UNSUPPORTED_TABLE:'目标表的主键、生成列、约束或存储类型需要另行处理。',
 TARGET_BASELINE_MYSQL84_REQUIRED:'MySQL 目标的基线核验需要 MySQL 8.4。'
});
Object.assign(messages.en,{
 targetOpenGaussBaselineHint:'Changes only supports ordinary openGauss row-store tables. Load and verify the original baseline first.',
 targetBaselineHint:'Verify existing target tables against the captured source snapshot. Changes start after verification and keep the existing business rows.',
 targetBaselineAcknowledged:'Baselines verified',
 TARGET_BASELINE_TABLE_MISSING:'A target table is missing. Provision the table and load the original baseline before resuming.',
 TARGET_BASELINE_PRIMARY_KEY_REQUIRED:'Each source table in the baseline check requires a primary key.',
 TARGET_BASELINE_ROW_COUNT_MISMATCH:'The target row count differs from the saved source baseline. Correct the target baseline before resuming.',
 TARGET_BASELINE_ROW_MISMATCH:'Target rows differ from the saved source baseline. Correct the target baseline before resuming.',
 TARGET_BASELINE_UNSUPPORTED_TABLE:'The target table’s primary key, generated columns, constraints or storage type require a separate plan.',
 TARGET_BASELINE_MYSQL84_REQUIRED:'Baseline verification for a MySQL target requires MySQL 8.4.'
});
let nodePage=null,nodeAfter='',nodeLoading=false,nodeTicket=0;
let clusterTaskPage=null,clusterTaskLoading=false,clusterTaskTicket=0;
let clusterTaskOpenTicket=0;
Object.assign(messages.zh,{OBSERVATION_STALE:'观察已过期',REGISTERING:'正在完成登记',UNOBSERVED:'等待首次观察',TASK_CONFIGURATION_NOT_APPLIED:'配置尚未在所属节点应用，请先处理创建或配置操作的错误。',OWNER_WAITING_LOCAL_OPERATION:'所属节点正在处理其他操作，稍后自动继续。',configurationActive:'当前有效',configurationDesired:'目标版本'});
Object.assign(messages.en,{OBSERVATION_STALE:'Observation expired',REGISTERING:'Admission in progress',UNOBSERVED:'Awaiting first observation',TASK_CONFIGURATION_NOT_APPLIED:'Configuration is not active on the owner; resolve the creation/configuration error first.',OWNER_WAITING_LOCAL_OPERATION:'Waiting for another local operation; retry continues automatically.',configurationActive:'Currently active',configurationDesired:'Desired version'});
Object.assign(messages.zh,{globalControl:'全局任务控制',ownerNode:'执行节点',ownerHelp:'新建和导入任务将交给所选节点。可选择建议节点或输入已登记的节点ID；离线节点的命令会等待。',ownerRequired:'请选择有效的执行节点。',tasksFirst:'首页',tasksNext:'下一页任务',taskPage:'当前页 / 可见任务总数',pageRunning:'当前页运行中的 Worker',pageAttention:'当前页需要关注',pagePending:'当前页待应用事务',globalTotal:'可见任务总数',globalScope:'操作交给所属节点执行；离线命令等待，未知结果需要核对。自动跨节点迁移尚未提供。',ownerObserved:'节点观察发布于',configurationPending:'目标配置尚未成为有效配置，请查看操作结果；拒绝提案会保留旧有效版本。',configurationAccepted:'配置提案已接受，等待所属节点应用。',globalNodesHelp:'所有入口读取同一任务权威并控制所属节点。节点失联显示未知；节点心跳不等于已经完成执行接管。',globalStop:'停止所属节点 Worker',globalWorker:'所属节点 Worker',DISPATCHED:'正在交付节点',ACCEPTED:'节点已持久接受',REJECTED:'已拒绝',CANCELLED:'已取消',OWNER_QUERY_UNAVAILABLE:'所属节点不在线或尚未完成注册，请稍后重试。',AGENT_NOT_REGISTERED:'执行节点尚未登记，请先启动该节点。',AGENT_DIRECTORY_CHANGED:'节点的数据目录身份不符，请恢复原目录并检查部署。',GLOBAL_TASK_IMPORT_REQUIRED:'已有本机任务需要先完成导入方案，不能直接切换全局模式。',GLOBAL_TASK_QUIESCENCE_REQUIRED:'切换全局协议前需正常停止旧成员，失联或心跳过期不能替代正常停止。',CONTROL_KEY_MISMATCH:'共享任务密钥不匹配，请检查各节点配置。',OWNER_COMMAND_EVIDENCE_REQUIRED:'本机操作回执缺失，需核对原状态后恢复。'});
Object.assign(messages.en,{globalControl:'Global task control',ownerNode:'Execution node',ownerHelp:'New/imported tasks run on the selected node. Choose a suggestion or enter a registered node ID; offline commands wait.',ownerRequired:'Choose a valid execution node.',tasksFirst:'First page',tasksNext:'Next tasks',taskPage:'This page / visible total',pageRunning:'Running workers on this page',pageAttention:'Attention on this page',pagePending:'Pending transactions on this page',globalTotal:'Visible task total',globalScope:'Actions execute on the owner. Offline commands wait; unknown results need reconciliation. Automatic node relocation is not available.',ownerObserved:'Owner observation published',configurationPending:'The proposed configuration is not active. Check the operation outcome; rejected proposals retain the previous active version.',configurationAccepted:'Configuration proposal accepted; waiting for the owner to apply it.',globalNodesHelp:'Every entry reads the same task authority and controls the owner. Offline state is unknown; heartbeats do not establish execution takeover.',globalStop:'Stop owner worker',globalWorker:'Owner worker',DISPATCHED:'Dispatching to owner',ACCEPTED:'Durably accepted by owner',REJECTED:'Rejected',CANCELLED:'Cancelled',OWNER_QUERY_UNAVAILABLE:'The owner is offline or not admitted yet; retry later.',AGENT_NOT_REGISTERED:'Start/register the execution node first.',AGENT_DIRECTORY_CHANGED:'The node directory identity differs; restore the original directory and review deployment.',GLOBAL_TASK_IMPORT_REQUIRED:'Existing local tasks need a reviewed import before enabling global mode.',GLOBAL_TASK_QUIESCENCE_REQUIRED:'Stop old members normally before upgrading; expiry/offline state is insufficient.',CONTROL_KEY_MISMATCH:'The shared task key differs; check member configuration.',OWNER_COMMAND_EVIDENCE_REQUIRED:'A local operation receipt is missing; reconcile original state before recovery.'});
let taskAfter='',taskHistory=[],taskTicket=0,taskLoading=false,ownerChoices=[],ownerNext=null,ownerLoaded=false,ownerLoading=false,ownerTicket=0;
let taskFilters={archive:'ACTIVE'},selectedDestination='';
let remoteTask=null;
Object.assign(messages.zh,{filterTaskId:'任务 ID',filterOwner:'执行节点 ID',taskSearch:'搜索任务',taskDesiredFilter:'期望状态',listArchive:'归档状态',listActive:'未归档',listAll:'全部',listPage:'第 {page} 页 · 本页 {count} 条',applyTaskFilter:'筛选任务',clearTaskFilter:'清除筛选',filteredTotal:'匹配的任务',noTaskMatch:'未找到匹配的任务',noTaskMatchHelp:'请调整搜索或筛选条件。',allTargets:'全部目标',targetBacklog:'待目标确认的日志事务'});
Object.assign(messages.en,{filterTaskId:'Task ID',filterOwner:'Execution node ID',taskSearch:'Search tasks',taskDesiredFilter:'Desired state',listArchive:'Archive status',listActive:'Unarchived',listAll:'All',listPage:'Page {page} · {count} on this page',applyTaskFilter:'Filter tasks',clearTaskFilter:'Clear filters',filteredTotal:'Matching tasks',noTaskMatch:'No matching tasks',noTaskMatchHelp:'Change the search or filters.',allTargets:'All destinations',targetBacklog:'Journal transactions awaiting destination acknowledgment'});

Object.assign(messages.zh,{nodeController:'管理入口',nodeAgent:'执行 Agent',OWNER_ROLE_REQUIRED:'所选节点只负责管理，不能执行任务，请选择执行 Agent。',TASK_OWNER_REQUIRED:'请指定执行 Agent。',CONTROLLER_OWNS_TASKS:'该节点仍拥有执行任务，请保留原节点和目录作为 Agent。',CONTROLLER_EXECUTION_DIRECTORY_NOT_EMPTY:'含执行任务的目录不能作为纯管理入口打开。'});
Object.assign(messages.en,{nodeController:'Management entry',nodeAgent:'Execution Agent',OWNER_ROLE_REQUIRED:'This node only serves management. Choose an execution Agent.',TASK_OWNER_REQUIRED:'Select an execution Agent.',CONTROLLER_OWNS_TASKS:'This node still owns tasks. Keep its original identity/directory as an Agent.',CONTROLLER_EXECUTION_DIRECTORY_NOT_EMPTY:'A directory with execution tasks cannot open as a controller-only entry.'});
Object.assign(messages.zh,{automaticPlacement:'自动分配执行 Agent',AGENT_PLACEMENT_UNAVAILABLE:'没有符合任务条件的在线 Agent。请检查任务槽、Worker 运行环境和日志库连通。',TASK_PLACEMENT_INVALID:'请选择自动分配或指定节点。'});
Object.assign(messages.en,{automaticPlacement:'Assign an Agent automatically',AGENT_PLACEMENT_UNAVAILABLE:'No online Agent qualified for this task. Check task capacity, the Worker runtime, and journal access.',TASK_PLACEMENT_INVALID:'Choose automatic assignment or select a node.'});
function globalTasks(){return session?.taskControlScope==='GLOBAL';}
function taskPlacementEnabled(){return globalTasks()||Boolean(session?.ratisTaskCommands);}
function clearTaskPages(){taskTicket++;taskAfter='';taskHistory=[];taskLoading=false;}
function clearTaskFilters(){taskFilters={archive:'ACTIVE'};selectedDestination='';$('task-filter').reset();}
function filteredTasks(){return Boolean(taskFilters.q||taskFilters.ownerNodeId||taskFilters.desired||taskFilters.archive!=='ACTIVE');}

function clearOwners(){
 ownerTicket++;ownerChoices=[];ownerNext=null;ownerLoaded=false;ownerLoading=false;
 $('task-owner').value='';$('create-owner').value='';
 $('task-auto-placement').checked=false;$('create-auto-placement').checked=false;
 $('owner-options').replaceChildren();
}
function renderOwners(){
 const enabled=taskPlacementEnabled()&&can('TASK_CREATE'),automatic=enabled&&globalTasks();
 $('task-owner-control').classList.toggle('hidden',!enabled);
 $('create-owner-row').classList.toggle('hidden',!enabled);
 $('create-placement-row').classList.toggle('hidden',!automatic);
 const globalOption=$('task-auto-placement'),wizardOption=$('create-auto-placement');
 globalOption.closest('label').classList.toggle('hidden',!automatic);
 globalOption.disabled=!automatic;wizardOption.disabled=!automatic;
 if(!automatic){globalOption.checked=false;wizardOption.checked=false;}
 const globalInput=$('task-owner'),wizardInput=$('create-owner');
 globalInput.disabled=!enabled||globalOption.checked;wizardInput.disabled=!enabled||wizardOption.checked;
 wizardInput.required=enabled&&!wizardOption.checked;
 $('owners-reload').disabled=ownerLoading;$('owners-more').disabled=ownerLoading;
 $('owners-more').classList.toggle('hidden',!ownerNext);
 if(enabled){
  if(session.nodeRole==='CONTROLLER'&&globalInput.value===session.nodeId)globalInput.value='';
  if(!globalInput.value){
   const choice=ownerChoices.find(node=>node.state==='HEALTHY')||ownerChoices[0];
   const preferred=session.nodeRole==='CONTROLLER'?choice?.id:session.nodeId;
   globalInput.value=preferred||'';
   if(!wizardInput.value)wizardInput.value=preferred||'';
  }
 }
 const options=$('owner-options');options.replaceChildren();
 for(const node of ownerChoices){
  const option=document.createElement('option');
  option.value=node.id;option.label=node.id+' · '+t(node.state||'UNKNOWN');
  options.append(option);
 }
}
async function loadOwners(after='',hops=0){
 if(!taskPlacementEnabled()||!can('TASK_CREATE')||ownerLoading)return;const ticket=++ownerTicket;ownerLoading=true;renderOwners();
 try{const page=await api('/nodes?limit=20'+(after?'&after='+encodeURIComponent(after):''));if(ticket!==ownerTicket)return;const nodes=after?[...ownerChoices]:[];for(const node of page.nodes||[])if((!node.role||['CONTROLLER_WORKER','AGENT'].includes(node.role))&&!nodes.some(value=>value.id===node.id))nodes.push(node);ownerChoices=nodes;ownerNext=page.next;ownerLoaded=true;}
 catch(error){if(ticket===ownerTicket)notify(error.message);}finally{if(ticket===ownerTicket){ownerLoading=false;renderOwners();}}
 if(ticket===ownerTicket&&!ownerChoices.length&&ownerNext&&ownerNext!==after&&hops<500)await loadOwners(ownerNext,hops+1);
}
function ownerSelection(){
 if(!taskPlacementEnabled())return{};
 const wizard=$('create-dialog').open;
 if($(wizard?'create-auto-placement':'task-auto-placement').checked)return{placement:'AUTO'};
 const id=$(wizard?'create-owner':'task-owner').value.trim();
 if(!/^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$/.test(id))throw new Error(t('ownerRequired'));
 return{ownerNodeId:id};
}
function localTaskPage(page,after,filters){
 const terms=(filters.q||'').toLowerCase().split(/\s+/).filter(Boolean);
 const rows=(page.tasks||[]).filter(task=>{
  const archived=task.desired==='ARCHIVED';
  if(filters.archive==='ACTIVE'&&archived||filters.archive==='ARCHIVED'&&!archived
     ||filters.desired&&task.desired!==filters.desired)return false;
  const text=[task.id,task.ownerNodeId,task.sourceDatabase,task.sourceCluster,task.targetSchema,task.sourceType,task.targetType]
   .filter(Boolean).join(' ').toLowerCase();
  return terms.every(term=>text.includes(term));
 }).sort((a,b)=>a.id<b.id?-1:a.id>b.id?1:0);
 const slice=rows.filter(task=>task.id>after).slice(0,21);
 return {...page,total:rows.length,tasks:slice.slice(0,20),next:slice.length>20?slice[19].id:null};
}
async function loadTaskPage(after=taskAfter,filters=taskFilters){
 const ticket=++taskTicket;taskLoading=true;
 const query=new URLSearchParams({limit:'20'});
 if(after)query.set('after',after);
 for(const [name,value] of Object.entries(filters))if(value)query.set(name,value);
 try{
  const result=await api('/tasks'+(globalTasks()?'?'+query:''));
  if(ticket!==taskTicket)return false;
  const global=globalTasks();
  let page=global?result:localTaskPage(result,after,filters);
  if(after&&!page.tasks?.length){
   query.delete('after');
   page=global?await api('/tasks?'+query):localTaskPage(result,'',filters);
   if(ticket!==taskTicket)return false;
   after='';taskHistory=[];
  }
  let visible=page.tasks||[];
  const remote=remoteTask;
  if(remote){
   try{
    const snapshot=await api('/tasks/'+encodeURIComponent(remote.id));
    if(ticket!==taskTicket||remote!==remoteTask)return false;
    remote.snapshot={...snapshot,ratisRemote:Boolean(snapshot.ownerNodeId&&snapshot.ownerNodeId!==session?.nodeId)};
   }catch(error){
    if(ticket!==taskTicket||remote!==remoteTask)return false;
    if([403,404].includes(error.status)){
     remoteTask=null;
     visible=visible.filter(task=>task.id!==remote.id);
     if(selected===remote.id){
      selected='';selectedDestination='';closeTaskDialogs();
     }
    }else remote.snapshot={...remote.snapshot,workerState:'UNKNOWN',statusAvailable:false,problem:error.code||'OWNER_QUERY_UNAVAILABLE'};
   }
   if(remoteTask===remote)visible=[...visible.filter(task=>task.id!==remote.id),remote.snapshot];
  }
  taskAfter=after;taskFilters=filters;latest={...page,tasks:visible,invalidConfigs:page.invalidConfigs||[]};return true;
 }finally{if(ticket===taskTicket)taskLoading=false;}
}
async function applyTaskFilters(filters){
 try{if(await loadTaskPage('',filters)){taskHistory=[];render();}}catch(error){render();notify(error.message);}
}
async function taskPage(direction){if(taskLoading)return;const before=taskAfter,history=[...taskHistory],after=direction==='first'?'':direction==='previous'?history.at(-1)||'':latest.next;if(after==null)return;
 try{if(await loadTaskPage(after)){taskHistory=!taskAfter||direction==='first'?[]:direction==='previous'?history.slice(0,-1):[...history,before];render();}}catch(error){render();notify(error.message);}
}
let activeView='tasks';
let taskDetailOpen=false,taskListScroll=0;
const viewTitleKeys={accounts:'accountsTitle',audit:'auditTitle',operations:'operationsGuide'};
Object.assign(messages.zh,{skipToContent:'跳到主要内容',darkTheme:'深色外观',loginOidc:'使用组织账号登录'});
Object.assign(messages.en,{skipToContent:'Skip to main content',darkTheme:'Dark theme',loginOidc:'Sign in with your organization'});
Object.assign(messages.zh,{
 operationsGuide:'运维指引',
 operationsTasks:'配置和检查同步任务',
 operationsTasksHelp:'在「连接」检查账号、目录和权限。在「同步任务」新建或导入任务。编辑已有任务时，从「配置和历史」预览映射、替换连接并查看版本。',
 operationsTaskManual:'配置、导出和恢复',
 operationsPipelineManual:'数据流与同步起点',
 operationsAdministration:'管理账号、节点与执行位置',
 operationsAdministrationHelp:'从「账号」设置用户、会话和组织登录。从「节点」检查成员、暂停执行或调整节点配置。任务卡片显示当前归属及历史指标。',
 operationsAccountsManual:'账号和权限手册',
 operationsNodesManual:'节点登记及恢复',
 operationsExecutionManual:'任务执行与状态',
 operationsRecovery:'诊断和恢复同步',
 operationsRecoveryHelp:'从任务详情打开「诊断」，核对故障阶段和原位点，再选择可用的恢复操作。数据核对、事务跳过及修补以任务权限和故障证据为准。',
 operationsRecoveryManual:'采集故障恢复',
 operationsFailuresManual:'失败事务的处理',
 operationsValidationManual:'数据校验与差异',
 operationsDeployment:'安装、升级和查看日志',
 operationsDeploymentHelp:'用部署手册选择单机、Docker、Linux 服务或 Kubernetes。Kubernetes 分别给出 Helm 和原生 YAML 命令。使用 Java 21 并保留原持久卷。',
 operationsDeploymentManual:'启动、日志和部署命令',
 operationsReleaseManual:'制品及外置 JDBC 驱动',
 operationsMigration:'离线迁移与已有目标接管',
 operationsMigrationHelp:'停止相关任务，在执行节点使用同一版本的应用和原存储。PostgreSQL 跨库先导出预检计划，再用 apply-postgres-cross-database-route。达梦用 prepare-dm-target-layout 和 apply-dm-target-layout。',
 operationsDamengManual:'达梦回执和归属迁移',
 operationsAdoptionManual:'接管既有目标及恢复约束',
 operationsAnalytical:'分析库对象与回执维护',
 operationsAnalyticalHelp:'从对应产品手册选择已验证的检查或迁移档案。记录原回执，在维护窗口使用同一份计划核对中断阶段。',
 operationsEvidence:'导出审计和核对消息回执',
 operationsEvidenceHelp:'在「安全审计」查看和导出当前页。全量审计和链校验从审计手册进入。消息回执和发布确认使用对应 Broker 的流程。',
 operationsAuditManual:'审计导出和校验',
 operationsMessagingManual:'消息目标与回执恢复'
});
Object.assign(messages.en,{
 operationsGuide:'Operations guide',
 operationsTasks:'Configure and check a task',
 operationsTasksHelp:'Use Connections to check accounts, catalogs and permissions. Create or import a pipeline from Pipelines. Use Configuration & history to review mappings, replace connections and inspect revisions.',
 operationsTaskManual:'Configuration, export and restore',
 operationsPipelineManual:'Pipelines and synchronization positions',
 operationsAdministration:'Manage accounts, nodes and execution',
 operationsAdministrationHelp:'Use Accounts for users, sessions and organization sign-in. Use Nodes to inspect members, hold execution and edit node settings. Task cards show ownership and historical metrics.',
 operationsAccountsManual:'Accounts and permissions',
 operationsNodesManual:'Node registration and recovery',
 operationsExecutionManual:'Task execution and states',
 operationsRecovery:'Diagnose and recover synchronization',
 operationsRecoveryHelp:'Open Diagnostics on the task to review the failure and original position. Task permissions and recorded evidence determine the available validation, transaction skip and repair actions.',
 operationsRecoveryManual:'Source capture recovery',
 operationsFailuresManual:'Failed transaction handling',
 operationsValidationManual:'Data validation and differences',
 operationsDeployment:'Install, upgrade and read logs',
 operationsDeploymentHelp:'Use the deployment guide for standalone, Docker, Linux services and Kubernetes. It has separate Helm and native YAML commands. Use Java 21 and retain existing persistent volumes.',
 operationsDeploymentManual:'Startup, logs and deployment commands',
 operationsReleaseManual:'Artifacts and external JDBC drivers',
 operationsMigration:'Offline migration and existing destination adoption',
 operationsMigrationHelp:'Stop the affected tasks and use the same application version and storage on the execution node. Export a plan before running apply-postgres-cross-database-route. For Dameng use prepare-dm-target-layout and apply-dm-target-layout.',
 operationsDamengManual:'Dameng receipt and ownership migration',
 operationsAdoptionManual:'Existing destination adoption and constraints',
 operationsAnalytical:'Maintain analytics objects and receipts',
 operationsAnalyticalHelp:'Choose a verified review or migration profile from the product guide. Record the original receipt and use the same plan to identify an interrupted phase.',
 operationsEvidence:'Export audits and check broker receipts',
 operationsEvidenceHelp:'Use Security audit to inspect and export the current page. Use the audit guide for full export and chain verification. Inspect message receipts using the broker-specific procedure.',
 operationsAuditManual:'Audit export and verification',
 operationsMessagingManual:'Messaging destinations and receipt recovery'
});
let lang=localStorage.getItem('rivomesh-language')||(navigator.language.startsWith('zh')?'zh':'en'),selected='',latest={tasks:[],invalidConfigs:[]},capabilities=[],session=null,sessionGeneration=0,busy=null,step=0;
let failureDialog=null,failureTicket=0,taskDeleteDialog=null,structureDialog=null,gaussDnRiskDialog=null;
const $=id=>document.getElementById(id),t=key=>messages[lang][key]||key;
const can=permission=>Boolean(session?.permissions?.includes(permission));
function closeTaskDialogs(){
 window.RivomeshWorkspaceMetrics?.close();taskDeleteDialog?.close();structureDialog?.close();gaussDnRiskDialog?.close();
 closeFailureEvidence();closeCaptureRecovery();closeWorkerDiagnostics();
 window.RivomeshRecovery?.close();window.RivomeshHandoff?.close();window.RivomeshValidation?.close();window.RivomeshEditor?.close();
}
function forgetSession(){if(activeView!=='tasks')view('tasks');window.RivomeshConnections?.clear();window.RivomeshSqlWorkspace?.clear();closeTaskDialogs();taskDetailOpen=false;taskListScroll=0;selected='';selectedDestination='';remoteTask=null;clearTaskFilters();window.RivomeshAccounts?.close();window.RivomeshAudit?.close();window.RivomeshWorkspaceAdvice?.close();window.RivomeshWorkspaceWrites?.close();sessionGeneration++;session=null;busy=null;clearTaskPages();clearOwners();clearNodes();clearDraft();$('create-dialog').close();capabilities=[];latest={tasks:[],invalidConfigs:[]};render();renderAdapters();}
const text=(tag,value,cls)=>{const e=document.createElement(tag);e.textContent=value;if(cls)e.className=cls;return e;};
const catalogObjectPaths = {
  DATABASE:'M3 5c0-4 14-4 14 0s-14 4-14 0Zm0 0v10c0 4 14 4 14 0V5M3 10c0 4 14 4 14 0',
  SCHEMA:'M2.5 5.5h6l2 2h7v9h-15z',
  TABLE:'M3 4h14v12H3zM3 8h14M8 8v8M3 12h14',
  VIEW:'M2 10s3.4-5 8-5 8 5 8 5-3.4 5-8 5-8-5-8-5zm10 0a2 2 0 1 1-4 0 2 2 0 0 1 4 0',
  COLUMN:'M4 4h12v12H4zM8 4v12M12 4v12',
  INDEX:'M3 5h2m3 0h9M3 10h2m3 0h9M3 15h2m3 0h9',
  STREAM:'M2 6h11l-2-2m2 2-2 2m-5 6h12l-2-2m2 2-2 2',
  KEY:'M10.5 8a3.5 3.5 0 1 1 2.1 3.2L7 17H3v-3l5.3-5.3'
};
function catalogObjectIcon(kind) {
  const ns = 'http://www.w3.org/2000/svg';
  const svg = document.createElementNS(ns, 'svg'), path = document.createElementNS(ns, 'path');
  svg.setAttribute('viewBox', '0 0 20 20');
  svg.setAttribute('aria-hidden', 'true');
  svg.setAttribute('class', 'sql-kind-icon sql-kind-' + kind.toLowerCase());
  path.setAttribute('d', catalogObjectPaths[kind] || catalogObjectPaths.TABLE);
  svg.append(path);
  return svg;
}

function catalogObjectKind(kind,type) {
 if(kind==='CATALOG')return 'DATABASE';
 if(kind==='TABLE'&&String(type).toUpperCase().includes('VIEW'))return 'VIEW';
 return kind==='TOPIC'?'STREAM':kind;
}
function layoutDialog(dialog,heading,close,content,actions,frame=text('div')){
 const header=text('div','','dialog-heading'),body=text('div','','dialog-content');
 close.type='button';
 header.append(heading,close);
 body.append(...content);
 frame.classList.add('dialog-frame');
 frame.append(header,body);
 if(actions){
  actions.classList.add('dialog-actions','dialog-footer');
  frame.append(actions);
 }
 dialog.classList.add('managed-dialog');
 dialog.append(frame);
}
function showManagedDialog(dialog){
 const opener=document.activeElement;
 dialog.addEventListener('close',()=>{
  if(opener?.isConnected||document.querySelector('dialog[open]'))return;
  const rebuilt=window.RivomeshConnections?.replacementFor?.(opener);
  if(rebuilt){
   rebuilt.focus({preventScroll:true});
   return;
  }
  const active=document.activeElement;
  if(active!==document.body&&!dialog.contains(active))return;
  const replacement=(opener?.id&&$(opener.id))
   ||(taskDetailOpen?$('task-list-back'):document.querySelector('#task-list .task-card.selected'))||$('tasks-nav');
  replacement.focus();
 },{once:true});
 dialog.showModal();
}
function openOperationsGuide(section){
 if(!session)return;
 view('operations');
 const guide=$('operations-view');
 if(section){
  for(const topic of guide.querySelectorAll('details'))topic.open=topic.id===section;
  $(section).querySelector('summary').focus();
 }
}
$('operations-nav').onclick=()=>openOperationsGuide('operations-tasks');
function translateOperationsManuals(){
 const language=lang==='zh'?'zh-CN':'en';
 for(const manual of $('operations-view').querySelectorAll('[data-operator-manual]'))
  manual.href='/operations/'+language+'/'+manual.dataset.operatorManual+'.md';
}
function translate(){translateOperationsManuals();if(failureDialog){failureDialog.querySelectorAll('[data-failure-label]').forEach(e=>e.textContent=t(e.dataset.failureLabel));const events=failureDialog.querySelector('.failure-event-list');if(events?._failureEvents)renderFailureEvents(events,events._failureEvents);}document.documentElement.lang=lang==='zh'?'zh-CN':'en';document.querySelectorAll('[data-i18n]').forEach(e=>e.textContent=t(e.dataset.i18n));$('language').textContent=lang==='zh'?'English':'中文';[0,1,2].forEach(i=>$('step-label-'+i).textContent=t('step'+i));render();renderAdapters();renderNodes();$('page-title').textContent=viewTitle(activeView);if($('create-dialog').open)wizardMode();window.RivomeshEditor?.translate();window.RivomeshAudit?.translate();window.RivomeshAccounts?.translate();window.RivomeshRecovery?.translate();window.RivomeshNodeSettings?.render();window.RivomeshWorkspaceMetrics?.render();window.RivomeshConnectionQueryWorkspace?.render();window.RivomeshSqlWorkspace?.render();window.RivomeshWorkspaceAdvice?.render();window.RivomeshWorkspaceWrites?.render();}
Object.assign(messages.zh,{
 JDBC_DRIVER_UNAVAILABLE:'驱动无法加载。检查执行节点的驱动文件和 classpath。',
 JDBC_DRIVER_JAVA_VERSION_UNSUPPORTED:'驱动要求更新的 Java。请提供与 Temurin 21 兼容的驱动。',
 JDBC_DRIVER_LINKAGE_INVALID:'驱动依赖不完整或冲突。请检查执行节点上的驱动和依赖版本。',
 POSTGRESQL_PUBLICATION_TRUNCATE_REQUIRED:'源发布需要包含 TRUNCATE。核对发布设置后重新执行检查。',
 POSTGRESQL_TRUNCATE_REQUIRES_PLAN:'源端包含清表操作。采集保留原断点，请审阅重建基线方案。'
});
Object.assign(messages.en,{
 JDBC_DRIVER_UNAVAILABLE:'The driver failed to load. Check the execution node driver file and classpath.',
 JDBC_DRIVER_JAVA_VERSION_UNSUPPORTED:'The driver needs a newer Java version. Supply a Temurin 21-compatible driver.',
 JDBC_DRIVER_LINKAGE_INVALID:'Driver dependencies are missing or conflicting. Check their versions on the execution node.',
 POSTGRESQL_PUBLICATION_TRUNCATE_REQUIRED:'The source publication needs TRUNCATE coverage. Review its settings and run Check again.',
 POSTGRESQL_TRUNCATE_REQUIRES_PLAN:'The source transaction truncates a table. Capture retains the original position while you review a new baseline.'
});
Object.assign(messages.zh,{
  JETSTREAM_PRECEDING_RECEIPT_LOST:'JetStream 上次已确认的消息缺失或正文已变化。请核对原流存储和消费者位点，恢复并校验原消息后再恢复投递。',
  JETSTREAM_OFFLINE_START_REQUIRES_EMPTY_STREAM:'用于新增目标的 JetStream 流已经有过写入。请使用专用的新流，并核对候选配置。',
  MESSAGE_DESTINATION_MISSING_REBUILD_REQUIRED:'已初始化的消息目标缺失。请核对入口和原存储，再恢复原资源或审阅重建计划。',
  JETSTREAM_METADATA_REJECTED:'JetStream 拒绝元数据读取。请核对当前账号对该流的读取权限。',
  MESSAGE_DESTINATION_CHANGED_REBUILD_REQUIRED:'消息流身份已变化。请恢复原流或审阅重建及消费缺口计划。',
  JETSTREAM_METADATA_UNAVAILABLE:'暂时无法读取 JetStream 元数据，服务会自动重试。'
});
Object.assign(messages.en,{
  JETSTREAM_PRECEDING_RECEIPT_LOST:'The last confirmed JetStream message is missing or its contents have changed. Verify the original stream storage and consumer positions, then restore and verify the original message before resuming.',
  JETSTREAM_OFFLINE_START_REQUIRES_EMPTY_STREAM:'The JetStream stream already has publication history. Use a new dedicated stream and review the candidate configuration.',
  MESSAGE_DESTINATION_MISSING_REBUILD_REQUIRED:'The initialized message destination is missing. Verify the endpoint and original storage, then restore the resource or review a rebuild plan.',
  JETSTREAM_METADATA_REJECTED:'JetStream rejected the metadata request. Verify that the current writer can read the stream.',
  MESSAGE_DESTINATION_CHANGED_REBUILD_REQUIRED:'The message stream identity changed. Restore the original stream or review a rebuild and consumer gap plan.',
  JETSTREAM_METADATA_UNAVAILABLE:'JetStream metadata is temporarily unavailable. The service retries automatically.'
});
function explain(code){return messages[lang][code]||(code&&code.startsWith('SQL_')?t('SQL'):t('UNKNOWN'))+(code?' ['+code+']':'');}
function notify(message){$('notice').textContent=message;$('notice').classList.remove('hidden');}
function requestId(){return 'ui_'+Array.from(crypto.getRandomValues(new Uint8Array(16)),v=>v.toString(16).padStart(2,'0')).join('');}
async function api(path,options={}){
 const generation=sessionGeneration;
 const r=await fetch('/api'+path,{...options,credentials:'same-origin',headers:{...(options.method&&options.method!=='GET'&&session?.csrfToken?{'X-CSRF-Token':session.csrfToken}:{}),...options.headers}});
 const data=await r.json();if(generation!==sessionGeneration)throw new Error(t('SESSION_CHANGED'));
 if(!r.ok){const e=new Error(explain(data.code));e.code=data.code;e.status=r.status;if(typeof data.detail==='string')e.detail=data.detail;if(r.status===401){forgetSession();showLogin();}throw e;}return data;
}
async function refresh(sessionVerified=false){
 let generation=sessionGeneration;
 if(!session||busy===generation)return;
 busy=generation;
 try{
  if(!sessionVerified){
   const recovered=await api('/session');
   if(session?.csrfToken&&session.csrfToken!==recovered.csrfToken){
    forgetSession();
    generation=sessionGeneration;
    busy=generation;
   }
   session=recovered;
  }
  if(!taskLoading)await loadTaskPage();
  if(generation!==sessionGeneration)return;
  if(!capabilities.length)capabilities=await api('/capabilities');
  if(taskPlacementEnabled()&&can('TASK_CREATE')&&!ownerLoaded)await loadOwners();
  if(generation!==sessionGeneration)return;
  const taskOnScreen=activeView==='tasks'?selected:null,scrollBefore=window.scrollY;
  render();renderAdapters();
  if(taskOnScreen!==null&&selected===taskOnScreen&&window.scrollY!==scrollBefore)
   window.scrollTo({left:window.scrollX,top:scrollBefore,behavior:'instant'});
  if(activeView==='nodes')await loadNodes();
  if(generation===sessionGeneration)$('last-refresh').textContent=new Date().toLocaleTimeString();
 }catch(error){
  if(generation===sessionGeneration)notify(error.message);
 }finally{
  if(busy===generation)busy=null;
 }
}
let authQueue=Promise.resolve();
let restoringSession=false;
const sessionChannel=typeof BroadcastChannel==='function'?new BroadcastChannel('rivomesh-session'):null;
function queueAuth(work){const result=authQueue.then(work);authQueue=result.catch(()=>{});return result;}
Object.assign(messages.zh,{
 loginAccountId:'账号',loginNewPassword:'新密码',loginSetupCode:'一次性认领码',
 loginClaim:'创建初始管理员',loginClaimHelp:'输入部署时生成的认领码，并为管理员设置至少 15 个字符的密码。',
 loginClaimed:'管理员已创建，请登录。',loginWithPassword:'改用密码登录',loginWithToken:'改用访问令牌登录',
 RATIS_SETUP_ALREADY_CLAIMED:'初始管理员已经创建，请登录。',
 ACCOUNT_PASSWORD_INVALID:'密码需至少 15 个字符。',
 ACCOUNT_PASSWORD_RATE_LIMITED:'尝试过多，请稍后再试。',
 RATIS_SETUP_REQUEST_INVALID:'请填写完整的认领或登录信息。'
});
Object.assign(messages.en,{
 loginAccountId:'Account',loginNewPassword:'New password',loginSetupCode:'One-time setup code',
 loginClaim:'Create initial administrator',loginClaimHelp:'Enter the setup code generated at deployment and choose a password of at least 15 characters.',
 loginClaimed:'Administrator created. Sign in to continue.',loginWithPassword:'Sign in with a password',loginWithToken:'Sign in with an access token',
 RATIS_SETUP_ALREADY_CLAIMED:'The initial administrator has already been created. Sign in to continue.',
 ACCOUNT_PASSWORD_INVALID:'Use at least 15 characters for the password.',
 ACCOUNT_PASSWORD_RATE_LIMITED:'Too many attempts. Try again later.',
 RATIS_SETUP_REQUEST_INVALID:'Fill in all setup or sign-in fields.'
});
let accessSetup=null,accessSetupLoading=false,passwordLogin=true;
function renderAccessSetup(){
 const managed=accessSetup?.managed===true,claim=managed&&accessSetup.required===true;
 $('login-form').classList.toggle('hidden',claim||managed&&passwordLogin);
 $('login-password-form').classList.toggle('hidden',claim||!managed||!passwordLogin);
 $('login-claim-form').classList.toggle('hidden',!claim);
 $('login-method-toggle').classList.toggle('hidden',!managed||claim);
 $('login-method-toggle').textContent=t(passwordLogin?'loginWithToken':'loginWithPassword');
}
async function loadAccessSetup(){
 if(accessSetupLoading)return;
 accessSetupLoading=true;
 try{
  const response=await fetch('/api/setup',{credentials:'same-origin'});
  if(!response.ok)return;
  const profile=await response.json();
  if(typeof profile?.managed!=='boolean'||typeof profile.required!=='boolean')return;
  accessSetup=profile;renderAccessSetup();
 }catch{}finally{accessSetupLoading=false;}
}
function showLogin(){
 if(!$('login-dialog').open)$('login-dialog').showModal();
 loadAccessSetup();loadOrganizationLogin();
}
if(sessionChannel)sessionChannel.onmessage=e=>{if(e.data?.type==='signed-out'){forgetSession();showLogin();queueAuth(revokeBrowserSession).catch(error=>notify(error.message));}};
function restoreSession(){
 if(restoringSession)return;
 const generation=sessionGeneration;
 restoringSession=true;
 queueAuth(async()=>{
  if(generation!==sessionGeneration)return;
  try{
   session=await api('/session');
   $('login-dialog').close();
   await refresh(true);
  }catch(error){
   if(generation===sessionGeneration)notify(error.message);
  }
 }).finally(()=>{restoringSession=false;});
}
function pollConsole(){
 if(document.hidden)return;
 if(session)refresh();
 else if(!$('login-dialog').open)restoreSession();
 else if(!accessSetup)loadAccessSetup();
}
async function revokeBrowserSession(){
 // Serialize behind an outstanding login: a delayed Set-Cookie must also be revoked.
 const response=await fetch('/api/session',{credentials:'same-origin',headers:{},keepalive:true});
 if(response.status===401)return;
 if(!response.ok)throw new Error(t('SESSION_LOGOUT_FAILED'));
 const current=await response.json();
 const revoked=await fetch('/api/session/logout',{method:'POST',credentials:'same-origin',keepalive:true,headers:{'X-CSRF-Token':current.csrfToken,'X-Request-ID':requestId()}});
 if(!revoked.ok&&revoked.status!==401)throw new Error(t('SESSION_LOGOUT_FAILED'));
}

Object.assign(messages.zh,{
 ratisNodeCommands:'在节点目录可以向已登记的任务提交启动、暂停或停止命令。任务所属节点离线时，命令等待节点恢复。',
 ratisNodeCommandReceipt:'查询命令回执',
 RATIS_COMMAND_QUEUED:'命令已提交，等待任务所属节点处理。',
 RATIS_COMMAND_RECEIPT_NOT_FOUND:'暂无共享命令回执。',
 RATIS_COMMAND_AUTHORITY_MOVED:'任务归属已切换，原节点的操作结果无法核实。',
 RATIS_TASK_COMMANDS_REQUIRED:'当前节点没有启用 Ratis 任务命令。',
 RATIS_COMMAND_KEY_REQUIRED:'节点缺少集群任务密钥。请恢复同一密钥后重启节点。',
 RATIS_COMMAND_POLICY_MISMATCH:'节点的任务密钥或命令队列容量与集群记录不符。',
 OWNER_QUERY_CAPACITY:'当前入口或任务正在处理查询，请稍后重试。',
 OWNER_QUERY_TIMEOUT:'任务所属节点未能及时返回查询，请稍后重试。',
 ratisOpenTask:'查看任务',ratisControl:'Ratis 集群任务控制',ratisTaskScope:'操作在任务所属节点执行。节点离线时可查询共享回执。',
 ratisTaskCatalog:'已登记的集群任务',ratisTaskReload:'刷新任务目录',ratisTaskEmpty:'本页暂无可见任务。',
 ratisTaskLookupId:'按完整任务 ID 查找',ratisTaskLookupInvalid:'请输入有效的任务 ID。',
 ratisPlacementPending:'等待执行节点导入配置',TASK_CREATED:'已创建任务，可以检查连接或启动。',
 HANDOFF_TASK_OWNER_REQUIRED:'任务尚未登记归属，请先在任务所在节点启动一次。'
});
Object.assign(messages.en,{
 ratisNodeCommands:'Send start, pause, or stop commands for registered tasks from the node registry. Commands wait while the task owner is offline.',
 ratisNodeCommandReceipt:'Check command receipt',
 RATIS_COMMAND_QUEUED:'The command is committed and waiting for the task owner.',
 RATIS_COMMAND_RECEIPT_NOT_FOUND:'There is no shared command receipt yet.',
 RATIS_COMMAND_AUTHORITY_MOVED:'Task ownership moved and the old command outcome is unconfirmed.',
 RATIS_TASK_COMMANDS_REQUIRED:'Ratis task commands are disabled on this node.',
 RATIS_COMMAND_KEY_REQUIRED:'The node is missing the cluster task key. Restore the shared key and restart the node.',
 RATIS_COMMAND_POLICY_MISMATCH:'The node task key or command queue capacity differs from the committed cluster policy.',
 OWNER_QUERY_CAPACITY:'An entry or task is already handling a query. Retry shortly.',
 OWNER_QUERY_TIMEOUT:'The task owner did not return the result in time. Retry shortly.',
 ratisOpenTask:'View pipeline',ratisControl:'Ratis cluster task control',ratisTaskScope:'Actions run on the execution node. Shared receipts are available while the owner is offline.',
 ratisTaskCatalog:'Registered cluster tasks',ratisTaskReload:'Refresh task catalog',ratisTaskEmpty:'No visible tasks on this page.',
 ratisTaskLookupId:'Find by exact task ID',ratisTaskLookupInvalid:'Enter a valid task ID.',
 ratisPlacementPending:'Waiting for the execution node to import the configuration',TASK_CREATED:'Pipeline created. Check connections or start it.',
 HANDOFF_TASK_OWNER_REQUIRED:'Start the task on its own node to register ownership first.'
});

const nodeCommandReceipts=new Map();
function routedTaskCatalogEnabled(){
 return can('TASK_READ')&&Boolean(session?.ratisTaskCommands||nodePage?.ratisTaskCommands);
}
function nodeTaskControls(row,node,task){
 if(!routedTaskCatalogEnabled()||!can('TASK_CONTROL'))return;
 const key=node.id+'/'+task.id, saved=nodeCommandReceipts.get(key);
 if(task.revision&&!task.placementPending&&task.desired!=='ARCHIVED'){
  const actions=task.desired==='RUNNING'?['PAUSE','STOP']:task.desired==='PAUSED'?['STOP']:['START'];
  for(const action of actions){
   const button=text('button',t(action.toLowerCase()),'quiet');
   button.type='button';button.dataset.ratisNodeCommand=action;button.dataset.nodeFocus=key+'/'+action;
   button.disabled=Boolean(saved&&(!saved.ownerNodeId||saved.ownerNodeId===node.id)&&['QUEUED','ACCEPTED'].includes(saved.phase));
   button.onclick=async()=>{
    button.disabled=true;
    const id=requestId(),endpoint='/tasks/'+encodeURIComponent(task.id)+'/actions';
    try{
     const receipt=await api(endpoint,{method:'POST',headers:{'Content-Type':'application/json','X-Request-ID':id},
      body:JSON.stringify({action,expectedRevision:task.revision,expectedOwnerNodeId:node.id})});
     nodeCommandReceipts.set(key,receipt);
     if(nodeCommandReceipts.size>50)nodeCommandReceipts.delete(nodeCommandReceipts.keys().next().value);
     renderNodes();
    }catch(error){notify(error.message);button.disabled=false;}
   };
   row.append(' ',button);
  }
 }
 const receipt=text('button',t('ratisNodeCommandReceipt'),'quiet');
 receipt.type='button';receipt.dataset.ratisNodeReceipt='';receipt.dataset.nodeFocus=key+'/receipt';
 receipt.onclick=async()=>{
  try{
   const latest=await api('/tasks/'+encodeURIComponent(task.id)+'/control-commands/'+encodeURIComponent(saved?.requestId||'latest'));
   nodeCommandReceipts.set(key,latest);renderNodes();
  }catch(error){notify(error.message);}
 };
 row.append(' ',receipt);
 if(saved)row.append(text('span',explain(saved.code),'subtle'));
}

function mountClusterTaskCatalog(){
 const catalog=$('cluster-task-catalog'),slot=$(activeView==='nodes'?'node-cluster-catalog-slot':'task-cluster-catalog-slot');
 if(catalog.parentElement!==slot)slot.append(catalog);
 catalog.classList.toggle('hidden',!routedTaskCatalogEnabled());
}
function renderClusterTasks(){
 mountClusterTaskCatalog();
 const root=$('cluster-task-list');
 root.replaceChildren();$('cluster-task-refresh').disabled=clusterTaskLoading;
 $('cluster-task-next').disabled=clusterTaskLoading;$('cluster-task-next').classList.toggle('hidden',!clusterTaskPage?.next);
 if(!routedTaskCatalogEnabled()||!clusterTaskPage)return;
 if(!clusterTaskPage.tasks.length)root.append(text('li',t('ratisTaskEmpty'),'subtle'));
 for(const task of clusterTaskPage.tasks){
  const row=text('li',task.id+' · '+task.ownerNodeId+' · ');
  row.append(badge(task.ownerState));
  if(task.placementPending)row.append(text('span',' · '+t('ratisPlacementPending')));
  else if(task.ownerState==='HEALTHY')row.append(text('span',' · '+t(task.workerState)));
  if(task.ownerState!=='HEALTHY'&&task.revision&&!task.placementPending&&can('ACCOUNT_ADMIN')){
   const recovery=text('button',t('nodeRecoverySteps'),'quiet');
   recovery.type='button';recovery.onclick=()=>window.RivomeshNodeRecovery?.open(task);
   row.append(' ',recovery);
  }
  if(!task.handoffPending){
   nodeTaskControls(row,{id:task.ownerNodeId},task);
   if(task.revision&&task.ownerState==='HEALTHY'){
    const details=text('button',t('ratisOpenTask'),'quiet');
    details.type='button';details.onclick=()=>openRatisTask(task.id);
    row.append(' ',details);
   }
   if(task.revision&&!task.placementPending&&can('TASK_CONFIG')){
    const configuration=text('button',t('configuration'),'quiet');
    configuration.type='button';configuration.onclick=()=>window.RivomeshEditor?.open({...task,ratisCatalog:true});
    row.append(' ',configuration);
   }
  }
  root.append(row);
 }
}
async function openRatisTask(id,report=message=>{if(message)notify(message);}){
 const ticket=++clusterTaskOpenTicket;
 try{
  const snapshot=await api('/tasks/'+encodeURIComponent(id));
  if(ticket!==clusterTaskOpenTicket)return;
  if(snapshot.id!==id)throw new Error(t('TASK_NOT_FOUND'));
  const task={...snapshot,ratisRemote:Boolean(snapshot.ownerNodeId&&snapshot.ownerNodeId!==session?.nodeId)};
  const previousId=remoteTask?.id;
  remoteTask=task.ratisRemote?{id,snapshot:task}:null;
  latest={...latest,tasks:[...latest.tasks.filter(existing=>existing.id!==id&&(existing.id!==previousId||!existing.ratisRemote)),task]};
  report('');openTaskDetail(id);
 }catch(error){if(ticket===clusterTaskOpenTicket)report(error.message);}
}
async function loadClusterTasks(after=''){
 if(!routedTaskCatalogEnabled()||clusterTaskLoading)return;
 const ticket=++clusterTaskTicket;clusterTaskLoading=true;renderClusterTasks();
 try{
  const page=await api('/cluster/tasks?limit=20'+(after?'&after='+encodeURIComponent(after):''));
  if(ticket!==clusterTaskTicket)return;
  clusterTaskPage=page;$('cluster-task-error').textContent='';
 }catch(error){if(ticket===clusterTaskTicket){clusterTaskPage=null;$('cluster-task-error').textContent=error.message;}}
 finally{if(ticket===clusterTaskTicket){clusterTaskLoading=false;renderClusterTasks();}}
}
function clearNodes(){window.RivomeshNodeSettings?.close();window.RivomeshVoters?.reset();window.RivomeshNodeRecovery?.reset();nodeCommandReceipts.clear();nodeTicket++;nodePage=null;nodeAfter='';nodeLoading=false;$('nodes-list').replaceChildren();$('nodes-state').replaceChildren();$('nodes-help').textContent='';$('nodes-loading').classList.add('hidden');$('nodes-error').textContent='';$('nodes-next').classList.add('hidden');clusterTaskTicket++;clusterTaskOpenTicket++;clusterTaskPage=null;clusterTaskLoading=false;$('cluster-task-error').textContent='';$('cluster-task-lookup').reset();$('cluster-task-lookup-result').textContent='';$('cluster-task-catalog').open=false;renderClusterTasks();}
Object.assign(messages.zh,{
 nodesOverview:'运行概况',nodesLoading:'正在读取节点状态',nodesStandalone:'单机模式',nodesRefreshed:'状态采集时间',
 nodesStandaloneHelp:'此节点管理并执行同步任务。',nodesLocalTitle:'本机节点',nodesAvailable:'运行正常',
 nodesHelp:'通过共享目录查看各节点的心跳和任务状态。任务由所属节点执行。',
 nodesTaskLimit:'可登记任务上限',nodesRunningLimit:'可并行运行任务',nodesHeap:'JVM 堆上限',
 nodesTechnical:'技术详情',nodesNodeId:'节点 ID',nodesJava:'Java 运行时',nodesCpu:'CPU 架构和可用核心',
 nodesTasks:'本节点任务',nodesNoTasks:'此节点暂无任务。',nodesEmpty:'当前没有可显示的节点。'
});
Object.assign(messages.en,{
 nodesOverview:'Overview',nodesLoading:'Loading node status',nodesStandalone:'Standalone',nodesRefreshed:'Status collected',
 nodesStandaloneHelp:'This node manages and runs synchronization tasks.',nodesLocalTitle:'Local node',nodesAvailable:'Operational',
 nodesHelp:'The shared registry shows node heartbeats and task status. Tasks run on their assigned nodes.',
 nodesTaskLimit:'Task registration limit',nodesRunningLimit:'Concurrent tasks',nodesHeap:'JVM heap limit',
 nodesTechnical:'Technical details',nodesNodeId:'Node ID',nodesJava:'Java runtime',nodesCpu:'CPU architecture and cores',
 nodesTasks:'Tasks on this node',nodesNoTasks:'There are no tasks on this node.',nodesEmpty:'There are no nodes to display.'
});
Object.assign(messages.zh,{executionPolicyTitle:'集群任务执行',nodeVoterOnly:'纯投票节点',stopClusterTasks:'停止全部任务',resumeClusterTasks:'解除集群停止',
 pauseNodeTasks:'暂停此节点的任务',resumeNodeTasks:'解除节点暂停',executionPolicyCommitted:'已提交。请在节点状态中确认执行结果。',
 executionPolicyHelp:'停止策略会保留各任务原先的运行、暂停或停止状态。解除策略后，原先应运行的任务会恢复。',
 executionDraining:'正在停止 Worker',executionQuiescent:'Worker 已全部退出',executionAllowed:'允许执行',
 CLUSTER_EXECUTION_STOPPED:'集群已请求停止',NODE_EXECUTION_PAUSED:'节点已请求暂停',EXECUTION_HELD:'执行已暂停',
 EXECUTION_POLICY_UNCONFIRMED:'正在确认集群执行策略',EXECUTION_POLICY_REVISION_CHANGED:'执行策略已变化，请刷新后重试。',
 EXECUTION_POLICY_NODE_NOT_MEMBER:'此节点已不在当前投票组内。'});
Object.assign(messages.en,{executionPolicyTitle:'Cluster execution',nodeVoterOnly:'Voting only',stopClusterTasks:'Stop all tasks',resumeClusterTasks:'Release cluster stop',
 pauseNodeTasks:'Pause tasks on this node',resumeNodeTasks:'Release node pause',executionPolicyCommitted:'Committed. Check the node status to confirm execution has stopped.',
 executionPolicyHelp:'Holds preserve each task’s desired state. Releasing a hold lets tasks configured to run resume.',
 executionDraining:'Stopping Workers',executionQuiescent:'All Workers have exited',executionAllowed:'Execution allowed',
 CLUSTER_EXECUTION_STOPPED:'Cluster stop requested',NODE_EXECUTION_PAUSED:'Node pause requested',EXECUTION_HELD:'Execution held',
 EXECUTION_POLICY_UNCONFIRMED:'Confirming cluster execution policy',EXECUTION_POLICY_REVISION_CHANGED:'The execution policy changed. Refresh and retry.',
 EXECUTION_POLICY_NODE_NOT_MEMBER:'This node is no longer a voting member.'});
let executionPolicyBusy=false;
async function changeExecutionPolicy(action,nodeId){
 const policy=nodePage?.executionPolicy;if(!policy||executionPolicyBusy)return;
 executionPolicyBusy=true;renderNodes();
 try{
  const body={action,expectedRevision:policy.revision,...(nodeId?{nodeId}:{})};
  await api('/cluster/execution',{method:'POST',headers:{'Content-Type':'application/json','X-Request-ID':requestId()},body:JSON.stringify(body)});
  notify(t('executionPolicyCommitted'));
 }catch(error){notify(error.message);}
 finally{executionPolicyBusy=false;await loadNodes();}
}
function renderExecutionPolicy(){
 const root=$('nodes-execution-policy'),policy=nodePage?.executionPolicy;
 root.replaceChildren();if(!policy)return;
 const panel=text('section','','callout'+(policy.stopped?' warning':''));
 panel.append(text('strong',t('executionPolicyTitle')),text('p',t(policy.stopped?'CLUSTER_EXECUTION_STOPPED':'executionAllowed')),
  text('p',t('executionPolicyHelp'),'subtle'));
 if(policy.clusterActionsAllowed){
  const action=text('button',t(policy.stopped?'resumeClusterTasks':'stopClusterTasks'),'quiet');
  action.type='button';action.disabled=executionPolicyBusy||nodeLoading;action.dataset.clusterExecution='';
  action.onclick=()=>changeExecutionPolicy(policy.stopped?'RESUME_ALL':'STOP_ALL');panel.append(action);
 }
 root.append(panel);
}
function nodeTime(value,timezone=false){
 const date=new Date(value||'');
 if(!Number.isFinite(date.getTime()))return text('span',t('nodesUnknown'));
 const formatted=new Intl.DateTimeFormat(lang==='zh'?'zh-CN':'en',{
  year:'numeric',month:'short',day:'numeric',hour:'2-digit',minute:'2-digit',second:'2-digit',hourCycle:'h23',
  ...(timezone?{timeZoneName:'short'}:{})
 }).format(date);
 const time=text('time',formatted);
 time.dateTime=value;time.title=value;
 return time;
}
function nodeValueList(className,fields){
 const list=text('dl','',className);
 for(const [label,value] of fields){
  const group=text('div','','node-field'),description=text('dd','');
  description.append(value??t('nodesUnknown'));
  group.append(text('dt',label),description);
  list.append(group);
 }
 return list;
}
function renderNodeOverview(standalone,ratis){
 const root=$('nodes-state'),raft=nodePage.raft,members=nodePage.voterConfiguration;
 const line=text('div','','nodes-overview-indicators');
 line.append(text('strong',t(standalone?'nodesStandalone':'nodesShared')));
 if(nodePage.clusterId)line.append(text('span',nodePage.clusterId,'badge'));
 if(ratis)line.append(text('span','Apache Ratis','badge'));
 if(ratis&&Number.isInteger(raft?.voters)&&Number.isInteger(raft?.requiredQuorum)){
  line.append(text('span',t('nodesVoters')+' '+raft.voters,'badge'),
   text('span',t('nodesQuorum')+' '+raft.requiredQuorum,'badge'));
  if(raft.transport==='MTLS'||raft.transport==='LOOPBACK')
   line.append(text('span',t(raft.transport==='MTLS'?'nodesTransportTls':'nodesTransportLocal'),'badge'));
  if(members?.certificatePins===true)line.append(text('span',t('nodesCertificatesPinned'),'badge'));
 }
 const collected=text('p','','subtle nodes-collected');
 collected.append(t('nodesRefreshed')+' · ',nodeTime(nodePage.observedAt,true));
 root.replaceChildren(line,collected);
 const help=standalone?'nodesStandaloneHelp':nodePage.ratisTaskCommands?'ratisNodeCommands':globalTasks()?'globalNodesHelp':'nodesHelp';
 $('nodes-help').textContent=t(help);
}
function renderNodeTasks(node,card){
 const tasks=text('section','','node-tasks');
 tasks.append(text('h3',t('nodesTasks')));
 if(!node.tasks?.length)tasks.append(text('p',t('nodesNoTasks'),'subtle'));
 else{
  const list=text('ul','','node-task-list');
  for(const task of node.tasks){
   const row=text('li','','node-task-row'),state=text('div','','node-task-status');
   state.append(badge(task.workerState||'UNKNOWN'));
   if(task.observedAt)state.append(nodeTime(task.observedAt));
   row.append(text('span',task.id,'node-task-id'),state);
   const actions=text('div','','node-task-actions');
   nodeTaskControls(actions,node,task);
   if(actions.childNodes.length)row.append(actions);
   list.append(row);
  }
  tasks.append(list);
 }
 card.append(tasks);
}
function renderNodeCard(node,{standalone,ratis,expanded}){
 const current=node.id===nodePage.localNodeId&&(!nodePage.localNodeEpoch||node.epoch===nodePage.localNodeEpoch);
 const card=text('article','','panel node-card'),header=text('header','','node-card-header');
 const identity=text('div','','node-identity'),name=standalone&&current?t('nodesLocalTitle'):node.id;
 const title=text('div','','node-name');
 const health=badge(node.state||'UNKNOWN');
 if(standalone&&node.state==='HEALTHY')health.textContent=t('nodesAvailable');
 title.append(text('h2',name),health);identity.append(title);
 const role=node.role==='CONTROLLER'?(ratis?'nodeVoterOnly':'nodeController'):node.role==='AGENT'?'nodeAgent':'nodesRole';
 const meta=text('p',t(role)+(current&&!standalone?' · '+t('nodesLocal'):''),'subtle node-meta');
 if(!standalone&&node.lastHeartbeat)meta.append(' · '+t('nodesHeartbeat')+' ',nodeTime(node.lastHeartbeat));
 identity.append(meta);
 header.append(identity);card.append(header);
 const allowed=!session?.nodeScope||session.nodeScope.includes(node.id);
 const actions=text('div','','node-card-actions');
 const routedHistory=ratis&&nodePage.ratisNodeMetrics&&node.state==='HEALTHY';
 if((current||routedHistory)&&allowed){
  const history=window.RivomeshWorkspaceMetrics?.button('/nodes/'+encodeURIComponent(node.id)+'/metrics',{},node.id,'node');
  if(history){history.dataset.nodeFocus=node.id+'/metrics';actions.append(history);}
 }
 const policy=nodePage.executionPolicy;
 if(policy?.nodeActionsAllowed&&node.role!=='CONTROLLER'&&nodePage.voterConfiguration?.members?.includes(node.id)&&allowed){
  const paused=policy.pausedNodes.includes(node.id),action=text('button',t(paused?'resumeNodeTasks':'pauseNodeTasks'),'quiet');
  action.type='button';action.disabled=executionPolicyBusy||nodeLoading;action.dataset.executionNode=node.id;
  action.dataset.nodeFocus=node.id+'/execute';
  action.onclick=()=>changeExecutionPolicy(paused?'RESUME_NODE':'PAUSE_NODE',node.id);actions.append(action);
 }
 if(nodePage.ratisTaskCommands&&node.state==='HEALTHY'){
  const settings=text('button',t('nodeSettingsTitle'),'quiet');
  settings.type='button';settings.dataset.settingsNode=node.id;settings.dataset.nodeFocus=node.id+'/settings';
  settings.onclick=()=>window.RivomeshNodeSettings?.open(node.id);actions.append(settings);
 }
 if(actions.childNodes.length)header.append(actions);
 if(policy&&node.executionHold){
  const observed=node.state==='HEALTHY'?' · '+t(node.executionQuiescent?'executionQuiescent':'executionDraining'):'';
  card.append(text('p',t(node.executionHold)+observed,'callout warning node-hold'));
 }
 const limits=[];
 if(node.role!=='CONTROLLER'){
  if(Number.isInteger(node.taskCapacity))limits.push([t('nodesTaskLimit'),String(node.taskCapacity)]);
  if(Number.isInteger(node.runningCapacity))limits.push([t('nodesRunningLimit'),String(node.runningCapacity)]);
 }
 if(Number.isFinite(node.heapBytes)&&node.heapBytes>0)
  limits.push([t('nodesHeap'),window.RivomeshConnectionMetrics?.formatQuantity(node.heapBytes,'bytes')||formatStorage(node.heapBytes)]);
 if(limits.length)card.append(nodeValueList('node-limits',limits));
 if(node.role!=='CONTROLLER'||node.tasks?.length)renderNodeTasks(node,card);
 const details=text('details','','node-technical'),summary=text('summary',t('nodesTechnical'));
 details.dataset.nodeTechnical=node.id;details.open=expanded.has(node.id);summary.dataset.nodeFocus=node.id+'/details';
 const fields=[[t('nodesNodeId'),text('code',node.id)],[t('nodesVersion'),node.version],[t('nodesJava'),node.jvm],
  [t('nodesCpu'),[node.architecture,Number.isInteger(node.processors)?node.processors:null].filter(value=>value!=null).join(' · ')||null]];
 if(!standalone)fields.push([t('nodesEpoch'),node.epoch==null?null:String(node.epoch)],
  [t('nodesExpires'),nodeTime(node.leaseExpiresAt)]);
 fields.push(['SHA256',node.artifactSha256?text('code',node.artifactSha256):null]);
 details.append(summary,nodeValueList('node-technical-fields',fields));card.append(details);
 return card;
}
function renderNodes(){
 window.RivomeshVoters?.render();
 window.RivomeshNodeRecovery?.render(nodePage);
 const root=$('nodes-list'),active=document.activeElement;
 const focus=root.contains(active)?active.dataset.nodeFocus:null;
 const expanded=new Set([...root.querySelectorAll('details[open][data-node-technical]')].map(details=>details.dataset.nodeTechnical));
 $('nodes-reload').disabled=nodeLoading||!can('ACCOUNT_ADMIN');$('nodes-next').disabled=nodeLoading;
 $('nodes-loading').classList.toggle('hidden',!nodeLoading||Boolean(nodePage));
 renderClusterTasks();renderExecutionPolicy();
 $('nodes-next').classList.toggle('hidden',!nodePage?.next);
 if(!nodePage){
  root.replaceChildren();$('nodes-state').replaceChildren();$('nodes-help').textContent='';
  return;
 }
 const standalone=nodePage.mode==='STANDALONE',ratis=nodePage.controlBackend==='RATIS';
 renderNodeOverview(standalone,ratis);
 const cards=(nodePage.nodes||[]).map(node=>renderNodeCard(node,{standalone,ratis,expanded}));
 root.replaceChildren(...(cards.length?cards:[text('p',t('nodesEmpty'),'subtle nodes-empty')]));
 if(focus)[...root.querySelectorAll('[data-node-focus]')].find(control=>control.dataset.nodeFocus===focus)?.focus({preventScroll:true});
 if(nodePage.localProblem)$('nodes-error').textContent=explain(nodePage.localProblem);
}
async function loadNodes(after=nodeAfter){
 if(!can('ACCOUNT_ADMIN')||nodeLoading)return;const ticket=++nodeTicket;nodeLoading=true;
 if(nodePage){$('nodes-reload').disabled=true;$('nodes-next').disabled=true;}
 else renderNodes();
 try{const page=await api('/nodes?limit=20'+(after?'&after='+encodeURIComponent(after):''));if(ticket!==nodeTicket)return;nodeAfter=after;nodePage=page;$('nodes-error').textContent='';}
 catch(error){if(ticket!==nodeTicket)return;nodePage=null;$('nodes-state').textContent='';$('nodes-error').textContent=error.message;}
 finally{if(ticket===nodeTicket){nodeLoading=false;renderNodes();}}
}
Object.assign(messages.zh,{MAINTENANCE:'维护锁定',DM_TARGET_MIGRATION_ACTIVE:'达梦迁移正在维护。使用原计划完成切换并核对回执，再启动任务。',CLICKHOUSE_DATA_MAINTENANCE_ACTIVE:'ClickHouse 迁移切点已预留。核对封存文件和原回执，解除维护后再启动。'});
Object.assign(messages.en,{MAINTENANCE:'Maintenance hold',DM_TARGET_MIGRATION_ACTIVE:'A Dameng migration is in progress. Resume it with the original plan and verify the receipt before starting the task.',CLICKHOUSE_DATA_MAINTENANCE_ACTIVE:'The ClickHouse migration cut is reserved. Verify the sealed intent and original receipt, then release the hold before starting.'});
function status(task){if(task.desired==='ARCHIVED')return 'ARCHIVED';if(task.status.run_state==='MAINTENANCE')return 'MAINTENANCE';if(task.workerState==='QUEUED'&&task.workerCapacity?.available===0)return 'WORKER_CAPACITY_WAIT';if(task.workerState!=='RUNNING')return task.workerState;if(task.status.run_state==='RUNNING'&&task.status.subscriptions?.some(s=>s.state==='PAUSED'))return 'PARTIAL_FAILURE';if(task.status.run_state==='RUNNING'&&task.status.subscriptions?.some(s=>s.state==='RUNNING'&&s.errorCode))return 'RETRYING';return task.status.run_state||task.workerState;}
function badge(value){return text('span',t(value),'badge '+(['RUNNING','STREAMING','SNAPSHOT_DONE','SUCCEEDED','AVAILABLE','VERIFIED','HEALTHY'].includes(value)?'good':['PAUSED','START_BLOCKED','CRASH_LOOP','FAILED','ERROR','PARTIAL_FAILURE','STALE'].includes(value)?'bad':['PENDING','MAINTENANCE','BACKOFF','WAITING_SOURCE','WORKER_CAPACITY_WAIT','RETRYING','PARTIALLY_VERIFIED','EXPERIMENTAL'].includes(value)?'warn':''));}
Object.assign(messages.zh,{
 taskListName:'任务名称',taskListRoute:'源端 → 目标端',taskListProgress:'同步进度',taskListState:'状态',
 taskListBack:'返回任务列表',taskDetailTitle:'同步任务详情',taskFullReading:'正在读取全量',taskFullWriting:'正在写入全量',
 taskFullAndStreaming:'全量完成 · 增量同步中',taskChangeStreaming:'增量同步中',taskChangeOnly:'仅增量',
 taskReadRows:'已读取 {rows} 行',taskConfirmedRows:'目标已确认 {rows} 行',taskSlowestRows:'最慢目标已确认 {rows} 行',
 taskTablesReady:'{done} 张表已读取',taskTablesComplete:'{done} / {total} 张表已确认',
 taskCountAndRows:'{tables} 张表 · {rows} 行',taskPendingCount:'{count} 笔待应用',
 taskSlotReleased:'Worker 槽位已释放',taskStopIntent:'设为停止状态',
 taskSyncBlocked:'同步受阻',taskStartBlocked:'同步未启动',taskSyncWaiting:'等待执行',taskSyncRetry:'准备重试',
 taskSyncHeld:'同步暂挂',taskSyncIdle:'同步已停止',taskSyncArchived:'历史进度',taskSyncUnknown:'等待状态更新',
 taskNoProgress:'暂无进度记录',taskReadPhase:'全量读取',taskWritePhase:'全量写入',
 taskFullAndChanges:'全量完成 · 增量',taskChangePhase:'增量同步',taskCapturedCount:'已采集至事务 {count}',
 taskSyncPartial:'部分目标受影响',OWNER_COMMAND_PENDING:'等待节点处理命令',TARGET_WRITER:'迁移写入中'
});
Object.assign(messages.en,{
 taskListName:'Pipeline',taskListRoute:'Source → destination',taskListProgress:'Progress',taskListState:'Status',
 taskListBack:'Back to pipelines',taskDetailTitle:'Pipeline details',taskFullReading:'Reading snapshot',taskFullWriting:'Writing snapshot',
 taskFullAndStreaming:'Snapshot complete · Streaming changes',taskChangeStreaming:'Streaming changes',taskChangeOnly:'Changes only',
 taskReadRows:'{rows} rows read',taskConfirmedRows:'{rows} rows confirmed by target',taskSlowestRows:'{rows} rows confirmed by slowest target',
 taskTablesReady:'{done} tables read',taskTablesComplete:'{done} / {total} tables confirmed',
 taskCountAndRows:'{tables} tables · {rows} rows',taskPendingCount:'{count} transactions pending',
 taskSlotReleased:'Worker slot released',taskStopIntent:'Set as stopped',
 taskSyncBlocked:'Sync blocked',taskStartBlocked:'Sync has not started',taskSyncWaiting:'Awaiting execution',taskSyncRetry:'Preparing to retry',
 taskSyncHeld:'Sync on hold',taskSyncIdle:'Sync stopped',taskSyncArchived:'Last recorded progress',taskSyncUnknown:'Awaiting status',
 taskNoProgress:'No progress recorded',taskReadPhase:'Snapshot read',taskWritePhase:'Snapshot delivery',
 taskFullAndChanges:'Snapshot complete · Changes',taskChangePhase:'Change stream',taskCapturedCount:'Captured through transaction {count}',
 taskSyncPartial:'Some targets affected',OWNER_COMMAND_PENDING:'Awaiting node command',TARGET_WRITER:'Migration writer active'
});
function taskCount(value){
 return /^(0|[1-9][0-9]*)$/.test(String(value))?BigInt(value):null;
}
function taskListMessage(key,values){
 const number=new Intl.NumberFormat(lang==='zh'?'zh-CN':'en');
 return t(key).replace(/\{(\w+)\}/g,(_,name)=>number.format(values[name]));
}
function taskSlotOccupied(task){return task.workerSlotOccupied??(task.workerState==='RUNNING');}
const taskStatusStyles = {
 RUNNING:['active','•'], STREAMING:['active','•'], DISCOVERY:['active','•'], SNAPSHOT:['active','•'],
 TARGET_SNAPSHOT:['active','•'], CATCHUP:['active','•'],
 SNAPSHOT_DONE:['complete','✓'], SUCCEEDED:['complete','✓'],
 ERROR:['blocked','!','taskSyncBlocked'], FAILED:['blocked','!','taskSyncBlocked'],
 START_BLOCKED:['blocked','!','taskStartBlocked'], CRASH_LOOP:['blocked','!','taskSyncBlocked'],
 PARTIAL_FAILURE:['partial','!','taskSyncPartial'],
 RETRYING:['retry','↻','taskSyncRetry'], BACKOFF:['retry','↻','taskSyncRetry'],
 WAITING_SOURCE:['waiting','…','taskSyncWaiting'], WORKER_CAPACITY_WAIT:['waiting','…','taskSyncWaiting'],
 QUEUED:['waiting','…','taskSyncWaiting'], OWNER_COMMAND_PENDING:['waiting','…','taskSyncWaiting'],
 READY:['waiting','…','taskSyncWaiting'], PENDING:['waiting','…','taskSyncWaiting'], REGISTERING:['waiting','…','taskSyncWaiting'],
 PAUSED:['held','Ⅱ','taskSyncHeld'], EXECUTION_HELD:['held','Ⅱ','taskSyncHeld'],
 MAINTENANCE:['held','Ⅱ','taskSyncHeld'], TARGET_WRITER:['held','Ⅱ','taskSyncHeld'],
 STOPPED:['idle','■','taskSyncIdle'], ARCHIVED:['idle','▣','taskSyncArchived'],
 UNKNOWN:['unknown','?','taskSyncUnknown'], STALE:['unknown','?','taskSyncUnknown'],
 OBSERVATION_STALE:['unknown','?','taskSyncUnknown'], UNOBSERVED:['unknown','?','taskSyncUnknown']
};
function taskStatusKey(task){
 const current=status(task);
 if(task.statusAvailable===false&&task.observedAt)return 'OBSERVATION_STALE';
 if(current==='UNKNOWN'&&Object.hasOwn(taskStatusStyles,task.ownerState))return task.ownerState;
 return Object.hasOwn(taskStatusStyles,current)?current:'UNKNOWN';
}
function renderTaskProducts(route,task){
 const products=[...new Set((task.destinations||[]).map(target=>target.product).filter(Boolean))];
 if(!products.length&&task.targetType)products.push(task.targetType);
 const connectors=window.RivomeshConnections;
 const signature=JSON.stringify([lang,task.sourceType,products,Boolean(connectors)]);
 if(route.dataset.products===signature)return;
 route.dataset.products=signature;
 function endpoint(product,side){
  const group=text('span','','task-product');
  group.dataset.taskEndpoint=side;
  const icon=connectors?.productIcon(product);
  if(icon)group.append(icon);
  group.append(text('span',connectors?.productLabel(product)||product));
  return group;
 }
 const content=[];
 if(task.sourceType)content.push(endpoint(task.sourceType,'source'));
 if(products.length){
  const destination=text('span','','task-product-destination');
  if(task.sourceType)destination.append(text('span','→','task-product-arrow'));
  const targets=text('span','','task-product-targets');
  for(const product of products)targets.append(endpoint(product,'target'));
  destination.append(targets);
  content.push(destination);
 }
 route.replaceChildren(...content);
}
function taskActivity(task,tone,caption){
 const s=task.status;
 const rows=taskCount(s.snapshot_rows),tables=taskCount(s.table_count),read=taskCount(s.completed_tables);
 const targets=(s.subscriptions||[]).filter(sub=>sub.syncMode!=='INCREMENTAL_ONLY');
 const changesOnly=Boolean(s.subscriptions?.length)&&targets.length===0;
 const phase=s.phase,finished=phase==='SNAPSHOT_DONE'||task.workerState==='SNAPSHOT_DONE';
 const moving=(tone==='active'||tone==='partial')&&taskSlotOccupied(task)&&!finished;
 const historical=!moving&&tone!=='complete';
 const values=[];
 let label=phase?t(phase):'', percent=null;
 if(finished){
  label=t('SNAPSHOT_DONE');
  if(rows!==null&&tables!==null)values.push(taskListMessage('taskCountAndRows',{tables,rows}));
  percent=100;
 }else if(phase==='SNAPSHOT'&&!changesOnly){
  label=t(historical?'taskReadPhase':'taskFullReading');
  if(rows!==null)values.push(taskListMessage('taskReadRows',{rows}));
  if(read!==null){
   values.push(taskListMessage('taskTablesReady',{done:read}));
   if(tables>0n)percent=Number((read<tables?read:tables)*100n/tables);
  }
 }else if(phase==='TARGET_SNAPSHOT'&&!changesOnly){
  label=t(historical?'taskWritePhase':'taskFullWriting');
  if(tables>0n&&targets.length&&s.snapshotAcknowledgments){
   const done=targets.reduce((lowest,sub)=>{
    const n=taskCount(s.snapshotAcknowledgments[sub.id])??0n;
    return n<lowest?n:lowest;
   },tables);
   values.push(taskListMessage('taskTablesComplete',{done,total:tables}));
   percent=Number(done*100n/tables);
   if(rows!==null && s.snapshotAcknowledgedRows){
    const confirmed=targets.reduce((lowest,sub)=>{
     const n=taskCount(s.snapshotAcknowledgedRows[sub.id])??0n;
     return n<lowest?n:lowest;
    },rows);
    values.push(taskListMessage(targets.length===1?'taskConfirmedRows':'taskSlowestRows',{rows:confirmed}));
   }
  }else if(rows!==null)values.push(taskListMessage('taskReadRows',{rows}));
 }else if(phase==='STREAMING'||phase==='CATCHUP'){
  const full=tables>0n&&!changesOnly;
  if(phase==='STREAMING')label=t(full?(historical?'taskFullAndChanges':'taskFullAndStreaming')
   :(historical?'taskChangePhase':'taskChangeStreaming'));
  if(full){
   if(rows!==null)values.push(taskListMessage('taskCountAndRows',{tables,rows}));
   if(historical)percent=100;
  }
  if(changesOnly)values.push(t('taskChangeOnly'));
  const pending=taskCount(s.pending_transactions);
  if(pending!==null)values.push(taskListMessage('taskPendingCount',{count:pending}));
 }else if(rows>0n)values.push(taskListMessage('taskReadRows',{rows}));
 if(historical){
  const captured=taskCount(s.captured_sequence??s.lastSequence);
  if(captured>0n)values.push(taskListMessage('taskCapturedCount',{count:captured}));
 }
 const retained=historical&&(finished||percent!==null||rows>0n||values.length>0);
 label=retained?[t('taskSyncArchived'),label].filter(Boolean).join(' · '):caption?t(caption):label||t('taskSyncUnknown');
 return {label,values:values.join(' · ')||(!moving&&!finished?t('taskNoProgress'):''),percent,moving,retained};
}
function taskProgressElement(className){
 const progress=text('span','',className),track=text('span','','task-progress-track');
 track.setAttribute('aria-hidden','true');
 track.append(text('span','','task-progress-fill'));
 progress.append(text('strong'),text('small'),track);
 return progress;
}
function renderTaskProgress(progress,task,statusKey){
 const [tone,,caption]=taskStatusStyles[statusKey],activity=taskActivity(task,tone,caption),track=progress.lastChild;
 progress.firstChild.textContent=activity.label;
 progress.children[1].textContent=activity.values;
 progress.dataset.taskTone=tone;
 track.classList.toggle('measured',activity.percent!==null);
 track.classList.toggle('flowing',activity.moving);
 track.classList.toggle('retained',activity.retained);
 const fill=activity.percent===null?'':activity.percent+'%';
 track.style.setProperty('--task-progress',fill);
 track.firstChild.style.width=fill;
}
function renderTaskBadge(indicator,statusKey){
 const [tone,mark]=taskStatusStyles[statusKey],label=t(statusKey),presentation=JSON.stringify([tone,mark,label]);
 indicator.dataset.taskTone=tone;
 if(indicator.dataset.presentation===presentation)return;
 indicator.dataset.presentation=presentation;
 const symbol=text('span',mark,'task-status-symbol');
 symbol.setAttribute('aria-hidden','true');
 indicator.replaceChildren(symbol,text('span',label));
}
function updateTaskPage(){
 $('task-list-page').classList.toggle('hidden',taskDetailOpen);
 $('task-detail-page').classList.toggle('hidden',!taskDetailOpen);
 $('task-detail-page').setAttribute('aria-label',t('taskDetailTitle'));
}
function openTaskDetail(id){
 if(!taskDetailOpen)taskListScroll=activeView==='tasks'?window.scrollY:0;
 if(selected!==id)selectedDestination='';
 selected=id;taskDetailOpen=true;
 view('tasks');render();
 $('task-list-back').focus();
 window.scrollTo(0,0);
}
function showTaskList(){
 const wasOpen=taskDetailOpen;taskDetailOpen=false;
 view('tasks');updateTaskPage();
 if(wasOpen){
  const card=[...$('task-list').children].find(row=>row.dataset.taskId===selected);
  (card||$('task-list-title')).focus({preventScroll:true});
  window.scrollTo(0,taskListScroll);
 }
}
function renderTaskList(){
 const list=$('task-list'),tasks=latest.tasks;
 $('task-list-columns').classList.toggle('hidden',!tasks.length);
 if(!tasks.length){
  const empty=text('div','','empty'),emptyKey=filteredTasks()?'noTaskMatch':(Array.isArray(session?.taskScope)||Array.isArray(session?.nodeScope))?'noGrantedTasks':'emptyTitle';
  const helpKey=emptyKey==='emptyTitle'?'emptyHelp':emptyKey+'Help';
  empty.append(text('h2',t(emptyKey)),text('p',t(helpKey)));
  const button=text('button',t('newTask'),'primary');button.disabled=!can('TASK_CREATE');button.onclick=openCreate;
  empty.append(button);list.replaceChildren(empty);return;
 }
 const existing=new Map([...list.children].map(row=>[row.dataset.taskId,row]));
 tasks.forEach((task,index)=>{
  let card=existing.get(task.id);
  if(!card){
   card=text('button','','task-card');card.type='button';card.dataset.taskId=task.id;
   const ident=text('span','','task-list-identity'),route=text('span','','task-list-route');
   ident.append(text('strong'),text('small'));
   route.append(text('strong','','task-products'),text('small'));
   const progress=taskProgressElement('task-list-progress');
   const state=text('span','','task-list-state');state.append(text('span','','task-status-badge'),text('small'),text('small'));
   const arrow=text('span','›','task-list-arrow');arrow.setAttribute('aria-hidden','true');
   card.append(ident,route,progress,state,arrow);
  }
  card.classList.toggle('selected',task.id===selected);
  const [ident,route,progress,state]=card.children;
  ident.firstChild.textContent=task.id;ident.lastChild.textContent=task.ownerNodeId?t('ownerNode')+' · '+task.ownerNodeId:'';
  renderTaskProducts(route.firstChild,task);
  const targetNames=[...new Set((task.destinations||[]).flatMap(target=>Object.values(target.mappings||{})))];
  const destination=targetNames.length===1?targetNames[0]:targetNames.length>1||task.targetCount>1?t('targetInstances')+' '+task.targetCount:task.targetSchema;
  route.lastChild.textContent=[task.sourceDatabase,destination].filter(Boolean).join(' → ');
  const current=status(task);
  const statusKey=taskStatusKey(task);
  renderTaskProgress(progress,task,statusKey);
  card.dataset.taskTone=progress.dataset.taskTone;
  renderTaskBadge(state.firstChild,statusKey);
  const s=task.status;
  const fault=s.error_code||s.worker_error_code||task.workerErrorCode||s.subscriptions?.find(sub=>sub.errorCode)?.errorCode;
  const stale=task.statusAvailable===false&&task.observedAt;
  state.children[1].textContent=stale?t('staleTaskObservation'):fault?explain(fault):'';
  state.lastChild.textContent=['SNAPSHOT_DONE','ERROR','START_BLOCKED'].includes(current)&&task.workerSlotOccupied===false?t('taskSlotReleased'):'';
  card.onclick=()=>{
   clusterTaskOpenTicket++;$('cluster-task-lookup-result').textContent='';
   if(remoteTask&&remoteTask.id!==task.id){
    latest={...latest,tasks:latest.tasks.filter(row=>row.id!==remoteTask.id||!row.ratisRemote)};
    remoteTask=null;
   }
   openTaskDetail(task.id);
  };
  if(list.children[index]!==card)list.insertBefore(card,list.children[index]||null);
  existing.delete(task.id);
 });
 for(const card of existing.values())card.remove();
}
$('task-list-back').onclick=showTaskList;
function render(){
 window.RivomeshAudit?.render();window.RivomeshAccounts?.render();window.RivomeshConnections?.render();
 mountClusterTaskCatalog();
 const sqlNavigation=$('query-workspace-nav'),nativeWorkspace=session?.sqlWorkspaceAvailable===true;
 sqlNavigation.textContent=t(nativeWorkspace?'query-workspace':'connectionQueryWorkspace');
 sqlNavigation.classList.toggle('hidden',nativeWorkspace?!can('ACCOUNT_ADMIN'):!session?.connectionQueryAvailable||can('ACCOUNT_ADMIN'));
 if(nativeWorkspace)sqlNavigation.removeAttribute('aria-haspopup');
 renderOwners();const global=globalTasks();document.querySelector('[data-i18n=localControl]').textContent=t(session?.ratisTaskCommands?'ratisControl':global?'globalControl':'localControl');
 $('task-filter').classList.toggle('hidden',!session);
 $('task-filter-owner').classList.toggle('hidden',!global);
 const paged=global||Boolean(latest.next)||taskHistory.length>0;
 for(const [key,pageLabel]of [['totalTasks',filteredTasks()?'filteredTotal':global?'globalTotal':'totalTasks'],['running',paged?'pageRunning':'running'],['attention',paged?'pageAttention':'attention'],['pendingTransactions',paged?'pagePending':'pendingTransactions']])document.querySelector('[data-i18n='+key+']').textContent=t(pageLabel);
 $('task-pagination').classList.toggle('hidden',!session||!paged);
 $('tasks-first').disabled=taskLoading||!taskHistory.length;$('tasks-previous').disabled=taskLoading||!taskHistory.length;$('tasks-next').disabled=taskLoading||!latest.next;
 $('task-page-status').textContent=t('listPage').replace('{page}',taskHistory.length+1).replace('{count}',latest.tasks.length);
 $('workspace-writes-nav').textContent=t('workspaceWrites');
 $('workspace-writes-nav').classList.toggle('hidden',!session?.workspaceWritesAvailable||!can('ACCOUNT_ADMIN'));
 $('workspace-advice-nav').textContent=t('workspaceAdvice');
 $('workspace-advice-nav').classList.toggle('hidden',!session?.workspaceAdviceAvailable||!can('ACCOUNT_ADMIN'));
 $('operations-nav').disabled=!session;
 $('nodes-nav').disabled=!can('ACCOUNT_ADMIN');$('new-task').disabled=!can('TASK_CREATE');$('import-task').disabled=!can('TASK_CREATE');$('session-info').textContent=session?session.id+' · '+t('ROLE_'+session.role)+(Array.isArray(session.taskScope)?' · '+t('taskScope')+' '+session.taskScope.length:'')+(Array.isArray(session.nodeScope)?' · '+t('nodeScope')+' '+session.nodeScope.length:''):'';$('session-info').title=[Array.isArray(session?.taskScope)?session.taskScope.join(', '):'',Array.isArray(session?.nodeScope)?t('nodeScope')+': '+session.nodeScope.join(', '):''].filter(Boolean).join(' | ');
 $('total-count').textContent=latest.total??latest.tasks.length;$('running-count').textContent=latest.tasks.filter(taskSlotOccupied).length;$('attention-count').textContent=latest.tasks.filter(x=>['PAUSED','START_BLOCKED','CRASH_LOOP','RETRYING','WAITING_SOURCE','ERROR','PARTIAL_FAILURE'].includes(status(x))||(x.problem&&x.problem!=='NOT_INITIALIZED')).length;$('pending-count').textContent=latest.tasks.reduce((n,x)=>n+(Number(x.status.pending_transactions)||0),0).toLocaleString();
 if(!latest.tasks.some(task=>task.id===selected)){
  selected=latest.tasks[0]?.id||'';selectedDestination='';taskDetailOpen=false;
 }
 renderTaskList();updateTaskPage();
 const task=latest.tasks.find(x=>x.id===selected),detail=$('task-detail');
 const restoreFocus=window.RivomeshValidation?.rememberFocus?.(detail,task?.id)
  ||window.RivomeshHandoff?.rememberFocus(detail,task?.id)
  ||window.RivomeshRecovery?.rememberReceiptFocus?.(detail,task?.id);
 renderDetail(task);restoreFocus?.();window.RivomeshHandoff?.sync();
 window.RivomeshEditor?.refreshState();const invalid=$('invalid-configs');invalid.replaceChildren();invalid.classList.toggle('hidden',!latest.invalidConfigs.length);if(latest.invalidConfigs.length){invalid.append(text('h2',t('invalid')));latest.invalidConfigs.forEach(x=>invalid.append(text('p',x.file+' · '+explain(x.code),'error')));}
}
Object.assign(messages.zh,{
 sourceExpectedVersion:'预期源库版本（可选）',
 SOURCE_ADAPTER_UNAVAILABLE:'该源类型尚未开放。',
 SOURCE_VERSION_PROFILE_INVALID:'请输入主版本和次版本，可加补丁号。',
 MYSQL_BINLOG_REQUIRED:'请在源库启用 binlog。',
 MYSQL_ROW_BINLOG_REQUIRED:'源库 binlog 必须使用 ROW 格式。',
 MYSQL_FULL_ROW_IMAGE_REQUIRED:'源库 binlog 必须使用 FULL 行镜像。',
 MYSQL_PARTIAL_JSON_UNSUPPORTED:'请关闭源库的部分 JSON 行镜像，并处理仍需读取的历史 binlog。',
 MYSQL_COMPRESSED_TX_UNSUPPORTED:'请关闭源库的事务压缩，并处理仍需读取的历史 binlog。',
 MYSQL_TAGGED_GTID_UNSUPPORTED:'源端包含带标签 GTID。请核对所需日志和受支持的源档案。',
 MYSQL_GTID_REQUIRED:'请使用完整 GTID 模式并启用 GTID 一致性。',
 MYSQL_REPLICA_UPDATES_REQUIRED:'请启用副本更新写入 binlog。',
 MYSQL_VERSION_PROFILE_MISMATCH:'实际 MySQL 版本与配置的预期版本不符。'
});
Object.assign(messages.en,{
 sourceExpectedVersion:'Expected source version (optional)',
 SOURCE_ADAPTER_UNAVAILABLE:'This source type is unavailable.',
 SOURCE_VERSION_PROFILE_INVALID:'Enter the major and minor version, with an optional patch number.',
 MYSQL_BINLOG_REQUIRED:'Enable binary logging on the source.',
 MYSQL_ROW_BINLOG_REQUIRED:'The source binary log must use ROW format.',
 MYSQL_FULL_ROW_IMAGE_REQUIRED:'The source binary log must use FULL row images.',
 MYSQL_PARTIAL_JSON_UNSUPPORTED:'Disable partial JSON row images and review the retained logs still needed for capture.',
 MYSQL_COMPRESSED_TX_UNSUPPORTED:'Disable transaction compression and review the retained logs still needed for capture.',
 MYSQL_TAGGED_GTID_UNSUPPORTED:'The source contains tagged GTIDs. Review the required logs and supported source profile.',
 MYSQL_GTID_REQUIRED:'Enable full GTID mode and GTID consistency.',
 MYSQL_REPLICA_UPDATES_REQUIRED:'Enable logging of replica updates.',
 MYSQL_VERSION_PROFILE_MISMATCH:'The MySQL server version differs from the configured version.'
});
messages.zh.captureLsn='已采集 LSN';messages.en.captureLsn='Captured LSN';
messages.zh.captureScn='已采集 SCN';messages.en.captureScn='Captured SCN';
Object.assign(messages.zh,{ownerControlLease:'执行节点控制租约',captureLease:'采集租约',lease_CLAIMED:'已持有',lease_EXPIRED:'已过期',lease_UNCLAIMED:'未持有',lease_UNKNOWN:'未知'});
Object.assign(messages.en,{ownerControlLease:'Execution node control lease',captureLease:'Capture lease',lease_CLAIMED:'Claimed',lease_EXPIRED:'Expired',lease_UNCLAIMED:'Unclaimed',lease_UNKNOWN:'Unknown'});

const pipelineFaultStages=new Set(['SOURCE_CONNECT','SOURCE_DISCOVERY','SOURCE_READ','SOURCE_DECODE',
 'SOURCE_SNAPSHOT','DDL','NORMALIZE','JOURNAL_STORAGE','JOURNAL_ACK']);
let captureRecoveryDialog;
function closeCaptureRecovery(){
 if(!captureRecoveryDialog)return;
 const dialog=captureRecoveryDialog;captureRecoveryDialog=null;
 dialog.close();dialog.remove();
}
Object.assign(messages.zh,{decodeBoundary:'原生 binlog 事务边界',decodeBoundaryScope:'仅核对到提交标记及受影响表，仍需原始事件内容才能审阅跳过。',retainCapture:'留存原始事务',capture_retain:'留存源证据',CAPTURE_EVIDENCE_RETAINED:'已留存原始源事务',MYSQL_BINLOG_CONTENT_REVIEW_UNAVAILABLE:'原始事务内容暂时无法读取。请核对原 binlog 和采集租约。'});
Object.assign(messages.en,{decodeBoundary:'Native binlog transaction boundary',decodeBoundaryScope:'The commit marker and affected tables are available. Reviewing a skip still requires the original event contents.',retainCapture:'Retain original transaction',capture_retain:'Retain source evidence',CAPTURE_EVIDENCE_RETAINED:'Original source transaction retained',MYSQL_BINLOG_CONTENT_REVIEW_UNAVAILABLE:'The original transaction is unavailable. Check the source binlog and capture lease.'});
Object.assign(messages.zh,{
 reviewCaptureExclusion:'审阅源事务跳过',capture_exclude:'源事务跳过',submitCaptureExclusion:'批准跳过并保持暂停',
 captureExclusionImpact:'跳过后，这笔事务的变更不会写入以下目标。请补齐数据并核对共同点后再接管。',
 captureExclusionAgreement:'我已核对这些表和目标，并接受这笔事务暂不投递。',
 captureExclusionReason:'跳过原因（至少 8 字）',
 CAPTURE_TRANSACTION_EXCLUDED:'源事务已跳过，任务仍暂停',CAPTURE_EXCLUSION_PROFILE_UNSUPPORTED:'当前表或目标类型需要人工重建方案。',
 CAPTURE_EXCLUSION_APPROVAL_REQUIRED:'请选择风险确认并填写跳过原因。',
 CAPTURE_EXCLUSION_APPROVAL_STALE:'审阅内容已变更，请刷新并重新留存证据。',
 CAPTURE_EXCLUSION_BOUNDARY_UNAVAILABLE:'源日志中无法重新验证该事务，请恢复原日志。',
 CAPTURE_EXCLUSION_ARCHIVE_REQUIRED:'请先留存原始事务。',
 sourceExclusionOpen:'任务存在未补核的源事务缺口。接管前请检查受影响表并补齐数据。',
 firstSourceExclusion:'首次源事务跳过在此序号之后',viewCaptureExclusions:'查看源事务缺口',captureExclusionsNext:'下一页源事务缺口'
});
Object.assign(messages.en,{
 reviewCaptureExclusion:'Review source transaction skip',capture_exclude:'Skip source transaction',submitCaptureExclusion:'Approve skip and keep paused',
 captureExclusionImpact:'The following destinations will miss the changes in this transaction. Repair and verify the data before cutover.',
 captureExclusionAgreement:'I reviewed these tables and destinations and accept that this transaction will be omitted.',
 captureExclusionReason:'Reason for the skip (at least 8 characters)',
 CAPTURE_TRANSACTION_EXCLUDED:'Source transaction skipped. The task remains paused.',
 CAPTURE_EXCLUSION_PROFILE_UNSUPPORTED:'These table or destination types need a rebuild plan.',
 CAPTURE_EXCLUSION_APPROVAL_REQUIRED:'Confirm the impact and enter a reason.',
 CAPTURE_EXCLUSION_APPROVAL_STALE:'The reviewed evidence changed. Refresh and retain the evidence again.',
 CAPTURE_EXCLUSION_BOUNDARY_UNAVAILABLE:'The transaction could not be verified in the source logs. Recover the original log.',
 CAPTURE_EXCLUSION_ARCHIVE_REQUIRED:'Retain the original transaction first.',
 sourceExclusionOpen:'This pipeline has an unreconciled source gap. Review and repair affected tables before cutover.',
 firstSourceExclusion:'First source transaction skip after sequence',viewCaptureExclusions:'View source gaps',captureExclusionsNext:'Next source gaps'
});
Object.assign(messages.zh,{
 schemaDriftTitle:'MySQL 结构差异',postgresSchemaDriftTitle:'PostgreSQL 结构差异',oracleSchemaDriftTitle:'Oracle PDB 结构差异',gaussSchemaDriftTitle:'GaussDB 结构差异',schemaDriftScope:'当前源目录与日志中记录的结构对比。当前目录可能包含后续 DDL。',
 schemaDriftCount:'变化的表',schemaDriftLimited:'仅显示前 64 张变化表。',
 schemaDriftNew:'新增表',schemaDriftMissing:'当前目录缺少',schemaDriftChanged:'结构变化',
 schemaDriftAdded:'新增列',schemaDriftRemoved:'移除列',schemaDriftModified:'修改列',
 schemaDriftIdentity:'行身份键已变化',schemaDriftOrder:'已有列的相对顺序已变化',schemaDriftIndexes:'源目录索引定义已变化',schemaDriftSame:'当前目录未见结构差异。',
 schemaDriftNoHistory:'日志中没有可用于对比的结构记录。',schemaDriftUnavailable:'当前无法核对结构差异。',
 mysqlQueryEvent:'MySQL 原始 binlog Query 事件',mysqlQueryUnavailable:'当前无可核对的原始 Query 事件。',
 mysqlQueryDigest:'解码 SQL 文本摘要',
 postgresTruncateReview:'审阅 PostgreSQL TRUNCATE 计划',postgresTruncateApprove:'批准重放事务',
 postgresTruncateConfirm:'我已核对所有源表、WAL 位点和受影响的目标。批准后需要手动恢复任务。',
 POSTGRESQL_TRUNCATE_APPROVED:'已批准原 WAL 事务，可以恢复任务。',
 mysqlDdlReview:'审阅结构变更计划',mysqlDdlApply:'批准并应用',mysqlDdlConfirm:'我已核对源 GTID、变更内容和目标表。',
 mysqlDdlIndexAdd:'新增索引',mysqlDdlIndexDrop:'删除索引',mysqlDdlIndexRename:'重命名索引',mysqlDdlPending:'已批准的分库结构变更正在恢复。已提交目标会重新核验，全部目标提交后才推进源断点。',
 MYSQL_DDL_MIGRATION_PENDING:'请完成已批准的结构变更，再恢复同步。',
 mysqlDdlPlanChanged:'故障代次已变化，请重新打开采集恢复。',
 MYSQL_DDL_MIGRATION_APPLIED:'已应用审批结构变更。任务已暂停，可从操作回执中的代次恢复采集。',
 MYSQL_DDL_OPERATION_REQUIRES_PLAN:'原事件超出审批结构变更的支持范围。',
 MYSQL_DDL_SOURCE_HEAD_CHANGED:'源已有后续事务，无法核对原 DDL 切点。',
 MYSQL_DDL_APPROVED_PLAN_CHANGED:'计划内容已变化，请重新审阅。',
 mysqlDdlUnique:'唯一索引',mysqlDdlOrdinary:'普通索引',
 oracleArchiveEvent:'Oracle 归档故障指纹',oracleArchiveEventUnavailable:'当前无可核对的原始故障指纹。',
 oracleArchiveWindow:'归档区间',oracleDecodedSqlDigest:'SQL 文本摘要',
 oracleArchiveAddNullableColumn:'归档中的可空列新增',oracleArchiveOperationUnavailable:'无法从保留归档重新核对该操作。',
 gaussDdlReview:'审阅 GaussDB DDL',gaussDdlApply:'应用已审阅 DDL',
 gaussDdlPolicy:'GaussDB 结构变更处理',gaussDdlPolicyAuto:'自动同步并继续',gaussDdlPolicyReview:'暂停并等待审阅',
 gaussDdlPolicyHelp:'默认自动重放已验证的 DDL。无法验证的事务会保留原断点。',
 gaussDdlBatchTitle:'同一事务内的列变更',
 gaussDdlSetDefault:'设置默认值',gaussDdlDropDefault:'移除默认值',gaussDdlWidenVarchar:'扩宽至',gaussDdlDropColumn:'删除列',
 GAUSSDB_DDL_DROP_COLUMN_DEPENDENCY_UNSUPPORTED:'待删除列涉及键、索引、约束或其他依赖，当前档案无法自动重放。请核对源端记录和目标端依赖。',
 GAUSSDB_DDL_DEFAULT_TYPE_UNSUPPORTED:'当前只能重放普通整数列的常量默认值变更。请核对列类型和整数范围。',
 GAUSSDB_DDL_VARCHAR_WIDENING_UNSUPPORTED:'仅支持从原断点扩宽普通 VARCHAR 列。请核对记录的列类型和长度。',
 gaussDdlBoundary:'断点处的 GaussDB 结构变更',gaussDdlStatements:'DDL 条目',gaussDdlMixed:'同时包含行变更',
 gaussDdlBoundaryUnavailable:'当前无法从原断点重读 DDL。可下载诊断日志查看 Worker 记录。',
 gaussDdlConfirm:'批准目标迁移并更新已验证的断点，随后手动恢复任务。',
 gaussDdlBackfill:'核对的回填行数',gaussDdlFormerConstraint:'已核实目标没有需要删除的旧约束',
 gaussDdlPending:'迁移已开始，可重新提交本计划以完成迁移。',
 GAUSSDB_DDL_REQUIRES_PLAN:'检测到 GaussDB 结构变更。可在采集恢复查看事务和校验结果。',
 GAUSSDB_DDL_MIGRATION_PENDING:'目标结构迁移尚未完成。可在诊断记录查看重试结果。',
 GAUSSDB_DDL_MIGRATION_APPLIED:'已应用 GaussDB DDL。请检查目标后恢复任务。',
 GAUSSDB_DDL_BATCH_UNSUPPORTED:'当前日志中的 DDL 组合超出支持范围，请核对原始事务。',
 GAUSSDB_DDL_BACKFILL_UNVERIFIED:'源端和目标端的回填值无法核对一致，请检查缺失、重复和非 ASCII 的编码。',
 GAUSSDB_DDL_TARGET_CONSTRAINT_REVIEW_REQUIRED:'目标存在旧名称或旧列上的唯一约束，需要单独核对。',
 GAUSSDB_DDL_SOURCE_CUT_CHANGED:'源端复制槽、目录或待重放事务发生变化，请重新核对。',
 GAUSSDB_DDL_ROW_STREAM_UNVERIFIED:'关闭 DDL 输出后，无法确认同一提交位置的行变更，已保留断点。',
 GAUSSDB_DDL_DELIVERY_NOT_DRAINED:'目标尚未确认变更前的事务，已保留结构变更前的断点。',
 oracleColumnReview:'审阅 Oracle 列新增',oracleColumnApply:'应用已审阅列新增',
 oracleColumnConfirm:'确认对下列订阅应用列新增，并保留原快照。',oracleClosedScn:'闭合归档 SCN',
 postgresRelationEvent:'PostgreSQL 原始发布结构',postgresRelationUnavailable:'当前无可核对的原始 Relation 消息。',
 postgresTruncateEvent:'PostgreSQL 原始 TRUNCATE 消息',postgresTruncateTables:'消息中的关系',
 postgresTruncateUnavailable:'当前无可核对的原始 TRUNCATE 消息。',postgresTruncateMore:'仅显示前 32 个关系。',
 postgresTruncateCatalog:'当前发布目录',postgresTruncateCatalogMatch:'OID 和名称均一致。',
 postgresTruncateCatalogNameUnknown:'当前找到同一 OID，原消息未保存名称。',
 postgresRelationColumns:'发布列',postgresRelationMore:'界面显示前 32 列。完整结构可从恢复 API 查看。',
 postgresRelationCatalogMatch:'当前发布对象的列布局与原始消息一致。',
 postgresRelationCatalogColumnsChanged:'当前发布对象的列布局已变化。',
 postgresRelationCatalogIdentityChanged:'当前发布对象的复制标识已变化。',
 postgresRelationCatalogReplaced:'当前发布目录中存在同名对象，OID 已变化。',
 postgresRelationCatalogRenamed:'原 OID 的对象在当前发布目录中已改名或移动。',
 postgresRelationCatalogMissing:'当前发布目录中找不到原对象。',
 postgresRelationCatalogUnavailable:'当前发布目录无法核对。'
});
Object.assign(messages.en,{
 schemaDriftTitle:'MySQL schema differences',postgresSchemaDriftTitle:'PostgreSQL schema differences',oracleSchemaDriftTitle:'Oracle PDB schema differences',gaussSchemaDriftTitle:'GaussDB schema differences',schemaDriftScope:'The current source catalog is compared with recorded journal schemas. It can include later DDL.',
 schemaDriftCount:'Changed tables',schemaDriftLimited:'Showing the first 64 changed tables.',
 schemaDriftNew:'New table',schemaDriftMissing:'Missing from current catalog',schemaDriftChanged:'Changed definition',
 schemaDriftAdded:'Added columns',schemaDriftRemoved:'Removed columns',schemaDriftModified:'Modified columns',
 schemaDriftIdentity:'Row identity changed',schemaDriftOrder:'Existing column order changed',schemaDriftIndexes:'Source index definitions changed',schemaDriftSame:'The current catalog has no visible structural differences.',
 schemaDriftNoHistory:'The journal has no recorded schema to compare.',schemaDriftUnavailable:'Schema differences are currently unavailable.',
 mysqlQueryEvent:'Original MySQL binlog Query event',mysqlQueryUnavailable:'The original Query event is unavailable.',
 mysqlQueryDigest:'Decoded SQL text digest',
 postgresTruncateReview:'Review PostgreSQL TRUNCATE',postgresTruncateApprove:'Approve transaction replay',
 postgresTruncateConfirm:'I verified all source tables, the WAL position and the affected destinations. Resume the task after approving.',
 POSTGRESQL_TRUNCATE_APPROVED:'Original WAL transaction approved. Resume the task to replay it.',
 mysqlDdlReview:'Review schema change',mysqlDdlApply:'Approve and apply',mysqlDdlConfirm:'I verified the source GTID, proposed change and destination tables.',
 mysqlDdlIndexAdd:'Add index',mysqlDdlIndexDrop:'Drop index',mysqlDdlIndexRename:'Rename index',mysqlDdlPending:'Resume the approved change. Rivomesh checks committed destinations and advances capture after all destinations commit.',
 MYSQL_DDL_MIGRATION_PENDING:'Complete the approved schema change before resuming synchronization.',
 mysqlDdlPlanChanged:'The failure generation has changed. Reopen capture recovery.',
 MYSQL_DDL_MIGRATION_APPLIED:'The approved schema change was applied. The task is paused at the resume generation in the receipt.',
 MYSQL_DDL_OPERATION_REQUIRES_PLAN:'The original event is outside the reviewed schema-change profile.',
 MYSQL_DDL_SOURCE_HEAD_CHANGED:'Later source transactions prevent verification of the original DDL cut.',
 MYSQL_DDL_APPROVED_PLAN_CHANGED:'The plan has changed. Review it again.',
 mysqlDdlUnique:'Unique index',mysqlDdlOrdinary:'Ordinary index',
 oracleArchiveEvent:'Blocked Oracle archive event',oracleArchiveEventUnavailable:'The original fault fingerprint is unavailable.',
 oracleArchiveWindow:'Archive interval',oracleDecodedSqlDigest:'SQL text digest',
 oracleArchiveAddNullableColumn:'Archived addition of a nullable column',oracleArchiveOperationUnavailable:'The archived operation could not be reverified.',
 gaussDdlReview:'Review GaussDB DDL',gaussDdlApply:'Apply reviewed DDL',
 gaussDdlPolicy:'GaussDB schema change policy',gaussDdlPolicyAuto:'Automatically replay and continue',gaussDdlPolicyReview:'Pause for review',
 gaussDdlPolicyHelp:'Verified DDL is replayed automatically by default. An unverified transaction keeps the original checkpoint.',
 gaussDdlBatchTitle:'Column changes in the same transaction',
 gaussDdlSetDefault:'Set default to',gaussDdlDropDefault:'Drop default',gaussDdlWidenVarchar:'Widen to',gaussDdlDropColumn:'Drop column',
 GAUSSDB_DDL_DROP_COLUMN_DEPENDENCY_UNSUPPORTED:'The column has a key, index, constraint, or other dependency. Review the recorded source schema and the destination dependencies before replaying.',
 GAUSSDB_DDL_DEFAULT_TYPE_UNSUPPORTED:'Only constant default changes on ordinary integer columns can be replayed. Check the column type and integer range.',
 GAUSSDB_DDL_VARCHAR_WIDENING_UNSUPPORTED:'Only widening ordinary VARCHAR columns from the original checkpoint is supported. Check the recorded column type and length.',
 gaussDdlBoundary:'GaussDB schema changes at the checkpoint',gaussDdlStatements:'DDL records',gaussDdlMixed:'Includes row changes',
 gaussDdlBoundaryUnavailable:'Cannot read DDL at the retained checkpoint. Download diagnostics for recorded Worker events.',
 gaussDdlConfirm:'Approve the destination migration and the verified checkpoint. Resume the task after it completes.',
 gaussDdlBackfill:'Verified backfill rows',gaussDdlFormerConstraint:'Verified old destination constraint is absent',
 gaussDdlPending:'Migration started. Submit this plan again to finish the migration.',
 GAUSSDB_DDL_REQUIRES_PLAN:'GaussDB schema change detected. See capture recovery for the transaction and verification result.',
 GAUSSDB_DDL_MIGRATION_PENDING:'The destination migration is pending. See diagnostics for retry results.',
 GAUSSDB_DDL_MIGRATION_APPLIED:'GaussDB DDL applied. Check the destination, then resume the task.',
 GAUSSDB_DDL_BATCH_UNSUPPORTED:'The logged DDL batch falls outside the supported profile. Inspect the original transaction.',
 GAUSSDB_DDL_BACKFILL_UNVERIFIED:'The source and destination backfill could not be matched. Check missing rows, duplicates and non-ASCII codes.',
 GAUSSDB_DDL_TARGET_CONSTRAINT_REVIEW_REQUIRED:'The destination has the former constraint name or a unique constraint on the old column. Review it separately.',
 GAUSSDB_DDL_SOURCE_CUT_CHANGED:'The source slot, catalog or pending transaction changed. Review the boundary again.',
 GAUSSDB_DDL_ROW_STREAM_UNVERIFIED:'The row stream could not be verified at the same commit with DDL output disabled. The checkpoint was retained.',
 GAUSSDB_DDL_DELIVERY_NOT_DRAINED:'The destination has unacknowledged transactions. The checkpoint before the schema change was retained.',
 oracleColumnReview:'Review Oracle column addition',oracleColumnApply:'Apply reviewed column addition',
 oracleColumnConfirm:'Apply the column addition to these destinations and retain their original snapshots.',oracleClosedScn:'Closed archive SCN',
 postgresRelationEvent:'Original PostgreSQL relation',postgresRelationUnavailable:'The original Relation message is unavailable.',
 postgresTruncateEvent:'Original PostgreSQL TRUNCATE message',postgresTruncateTables:'Relations in the message',
 postgresTruncateUnavailable:'The original TRUNCATE message is unavailable.',postgresTruncateMore:'Showing the first 32 relations.',
 postgresTruncateCatalog:'Current publication catalog',postgresTruncateCatalogMatch:'The OID and name both match.',
 postgresTruncateCatalogNameUnknown:'The OID matches. The original message did not record a name.',
 postgresRelationColumns:'Published columns',postgresRelationMore:'Showing the first 32 columns. The recovery API includes the complete descriptor.',
 postgresRelationCatalogMatch:'The current published column layout matches the original message.',
 postgresRelationCatalogColumnsChanged:'The current published column layout has changed.',
 postgresRelationCatalogIdentityChanged:'The current replica identity has changed.',
 postgresRelationCatalogReplaced:'The current publication contains an object with the same name and a different OID.',
 postgresRelationCatalogRenamed:'The original OID now belongs to a renamed or moved object in the publication.',
 postgresRelationCatalogMissing:'The original object is absent from the current publication.',
 postgresRelationCatalogUnavailable:'The current publication could not be checked.'
});
function showSourceSchemaDrift(content,review){
 const titles={CURRENT_MYSQL_CATALOG_VS_JOURNAL:'schemaDriftTitle',
  CURRENT_POSTGRESQL_PUBLICATION_VS_JOURNAL:'postgresSchemaDriftTitle',
  CURRENT_ORACLE_PDB_CATALOG_VS_JOURNAL:'oracleSchemaDriftTitle',CURRENT_GAUSSDB_CATALOG_VS_JOURNAL:'gaussSchemaDriftTitle'};
 if(!Object.hasOwn(titles,review?.scope))return;
 const title=titles[review.scope];
 const section=text('section','','callout');
 section.append(text('h3',t(title)),text('p',t('schemaDriftScope')));
 if(review.state==='CHANGES_VISIBLE'){
  const tableLabels={TABLE_ADDED:'schemaDriftNew',TABLE_MISSING:'schemaDriftMissing',TABLE_CHANGED:'schemaDriftChanged'};
  const tables=text('ul');
  section.append(text('p',t('schemaDriftCount')+' · '+review.changedTables),tables);
  for(const row of review.tables.slice(0,64)){
   const detail=text('li',row.database+'.'+row.table+' · '+t(tableLabels[row.change]));
   const columns=text('ul');
   for(const [key,label] of [['added','schemaDriftAdded'],['removed','schemaDriftRemoved'],['modified','schemaDriftModified']]){
    const count=row.columns[key+'Count'];
    if(count>0)columns.append(text('li',t(label)+' ('+count+') · '+row.columns[key].slice(0,32).join(', ')));
   }
   if(row.identityChanged)columns.append(text('li',t('schemaDriftIdentity')));
   if(row.columnOrderChanged)columns.append(text('li',t('schemaDriftOrder')));
   if(row.indexesChanged)columns.append(text('li',t('schemaDriftIndexes')));
   if(columns.children.length)detail.append(columns);
   tables.append(detail);
  }
  if(review.detailsLimited)section.append(text('p',t('schemaDriftLimited')));
 }else{
  const labels={NO_VISIBLE_CHANGE:'schemaDriftSame',NO_JOURNAL_SCHEMA:'schemaDriftNoHistory',UNAVAILABLE:'schemaDriftUnavailable'};
  section.append(text('p',t(labels[review.state]||'schemaDriftUnavailable')));
 }
 content.append(section);
}
function showMysqlQueryEvent(content,review){
 if(!review)return;
 const section=text('section','','callout');
 section.append(text('h3',t('mysqlQueryEvent')));
 if(review.state==='OBSERVED'&&review.event){
  const event=review.event;
  section.append(text('p',event.transactionId),text('p',`${event.logFile} · ${event.startOffset}–${event.endOffset}`));
  if(event.defaultDatabase)section.append(text('p',event.defaultDatabase));
  section.append(text('code',review.fingerprint),text('p',t('mysqlQueryDigest')+' · '+event.decodedSqlSha256));
 }else{
  section.append(text('p',t('mysqlQueryUnavailable')),text('code',review.code||''));
 }
 content.append(section);
}
function oracleColumnType(column){
 return column.oracleType??'NUMBER('+column.precision+','+column.scale+')';
}
function showOracleArchiveEvent(content,review,operation){
 if(!review)return;
 const section=text('section','','callout');
 section.append(text('h3',t('oracleArchiveEvent')));
 if(review.state==='OBSERVED'&&review.event){
  const event=review.event;
  section.append(text('p',`SCN ${event.eventScn} · ${event.kind} · ${event.recordSetId} / ${event.statementSequence}`),
   text('p',t('oracleArchiveWindow')+` · [${event.archiveStartScn}, ${event.archiveEndScnExclusive})`),
   text('code',review.fingerprint),
   text('p',t('oracleDecodedSqlDigest')+' · '+event.decodedSqlSha256));
  if(operation?.state==='MATCHED'&&['ADD_NULLABLE_NUMBER','ADD_NULLABLE_DATE','ADD_NULLABLE_RAW'].includes(operation.kind)){
   section.append(text('p',t('oracleArchiveAddNullableColumn')+' · '+operation.owner+'.'+operation.table+'.'+operation.column
    +' '+oracleColumnType(operation)));
  }else if(operation?.state==='UNAVAILABLE'){
   section.append(text('p',t('oracleArchiveOperationUnavailable')),text('code',operation.code||''));
  }
 }else{
  section.append(text('p',t('oracleArchiveEventUnavailable')),text('code',review.code||''));
 }
 content.append(section);
}
function showPostgresRelationEvent(content,review,catalog){
 if(!review)return;
 const section=text('section','','callout');
 section.append(text('h3',t('postgresRelationEvent')));
 if(review.state==='OBSERVED'&&review.event){
  const event=review.event,columns=text('ul');
  section.append(text('p',event.namespace+'.'+event.relation+' · LSN '+event.transactionFinalLsn),
   text('code',review.fingerprint),text('p',t('postgresRelationColumns')+' · '+event.columns.length),columns);
  for(const column of event.columns.slice(0,32))
   columns.append(text('li',column.name+' · OID '+column.typeOid+' · typmod '+column.typeModifier));
  if(event.columns.length>32)section.append(text('p',t('postgresRelationMore')));
  const catalogLabels={MATCH:'postgresRelationCatalogMatch',COLUMN_LAYOUT_CHANGED:'postgresRelationCatalogColumnsChanged',
   REPLICA_IDENTITY_CHANGED:'postgresRelationCatalogIdentityChanged',RELATION_REPLACED:'postgresRelationCatalogReplaced',
   RELATION_RENAMED:'postgresRelationCatalogRenamed',RELATION_NOT_PUBLISHED:'postgresRelationCatalogMissing',
   UNAVAILABLE:'postgresRelationCatalogUnavailable'};
  if(Object.hasOwn(catalogLabels,catalog?.state)){
   const detail=catalog.currentRelationOid==null?'':' · OID '+catalog.currentRelationOid;
   section.append(text('p',t(catalogLabels[catalog.state])+detail));
   if(catalog.state==='UNAVAILABLE'&&catalog.code)section.append(text('code',catalog.code));
  }
 }else{
  section.append(text('p',t('postgresRelationUnavailable')),text('code',review.code||''));
 }
 content.append(section);
}
function showPostgresTruncateEvent(content,review,catalog){
 if(!review)return;
 const section=text('section','','callout');
 section.append(text('h3',t('postgresTruncateEvent')));
 if(review.state==='OBSERVED'&&review.event){
  const event=review.event,relations=text('ul');
  section.append(text('p','LSN '+event.transactionFinalLsn+' · '+(event.cascade?'CASCADE':'RESTRICT')
    +' · '+(event.restartIdentity?'RESTART IDENTITY':'CONTINUE IDENTITY')),
   text('code',review.fingerprint),text('p',t('postgresTruncateTables')+' · '+event.relations.length),relations);
  for(const relation of event.relations.slice(0,32)){
   const oid='OID '+relation.relationOid;
   relations.append(text('li',relation.recordedNamespace==null?oid:
    relation.recordedNamespace+'.'+relation.recordedRelation+' · '+oid));
  }
  if(event.relations.length>32)section.append(text('p',t('postgresTruncateMore')));
  if(catalog?.state==='CHECKED'&&Array.isArray(catalog.relations)){
   const current=text('ul'),labels={MATCH:'postgresTruncateCatalogMatch',
    OID_MATCH_WITHOUT_RECORDED_NAME:'postgresTruncateCatalogNameUnknown',
    RELATION_REPLACED:'postgresRelationCatalogReplaced',RELATION_RENAMED:'postgresRelationCatalogRenamed',
    RELATION_NOT_PUBLISHED:'postgresRelationCatalogMissing'};
   for(const relation of catalog.relations.slice(0,32)){
    const detail=relation.currentRelationOid==null?'':` · ${relation.currentNamespace}.${relation.currentRelation} · OID ${relation.currentRelationOid}`;
    current.append(text('li',`OID ${relation.relationOid} · ${t(labels[relation.state])}${detail}`));
   }
   section.append(text('h4',t('postgresTruncateCatalog')),current);
  }else if(catalog?.state==='UNAVAILABLE'){
   section.append(text('p',t('postgresRelationCatalogUnavailable')));
   if(catalog.code)section.append(text('code',catalog.code));
  }
 }else{
  section.append(text('p',t('postgresTruncateUnavailable')),text('code',review.code||''));
 }
 content.append(section);
}
function showDdlApproval(content,dialog,task,report){
 const truncate=report.postgresTruncateReviewAvailable,oracle=report.oracleColumnReviewAvailable;
 const gauss=report.gaussDdlReviewAvailable;
 if(!(truncate||oracle||gauss||report.mysqlDdlReviewAvailable)||!can('TASK_CONFIG')||task.operations.some(op=>op.status==='PENDING')
    ||!Number.isSafeInteger(report.errorGeneration)||!task.revision)return;
 const section=text('section','','callout'),review=text('button',t(truncate?'postgresTruncateReview':oracle?'oracleColumnReview':gauss?'gaussDdlReview':'mysqlDdlReview'),'quiet'),details=text('div');
 const endpoint='/tasks/'+encodeURIComponent(task.id)+(truncate?'/postgres-truncate/':oracle?'/oracle-column/':gauss?'/gauss-ddl/':'/mysql-ddl/');
 const scope={expectedRevision:task.revision,failureGeneration:report.errorGeneration};
 const headers={'Content-Type':'application/json'};
 section.append(review,details);
 review.onclick=async()=>{
  review.disabled=true;
  details.replaceChildren(text('p',t('pending')));
  try{
   const {plan,sha256,commitInProgress}=await api(endpoint+'review',{method:'POST',headers,body:JSON.stringify(scope)});
   if(captureRecoveryDialog!==dialog)return;
   if(plan?.failureGeneration!==scope.failureGeneration||!(/^[0-9a-f]{64}$/).test(sha256))
    throw new Error(t('mysqlDdlPlanChanged'));
   const relations=truncate?plan.event?.relations:null;
   const cuts=truncate?(plan.relationCuts??[{destinations:plan.destinations}]):null;
   if(truncate&&(!relations?.length||!plan.event.transactionFinalLsn||cuts.length!==relations.length
      ||relations.some((relation,i)=>!relation.recordedNamespace||!relation.recordedRelation
       ||!Object.keys(cuts[i]?.destinations??{}).length||((plan.relationCuts)&&cuts[i].relationOid!==relation.relationOid))))
    throw new Error(t('mysqlDdlPlanChanged'));
   if(!truncate&&!plan.destinations)throw new Error(t('mysqlDdlPlanChanged'));
   const gaussBatch=gauss?plan.columnBatch:null;
   if(gaussBatch&&(!Array.isArray(gaussBatch)||!gaussBatch.length||gaussBatch.some(member=>
    !member.change?.schema||!member.change.table||!member.change.column||!member.destination?.relation
    ||(member.change.columnDefault
     ? !/^[a-f0-9]{64}$/.test(member.destination.defaultBeforeHash||'')
       ||(member.change.columnDefault.integerValue!=null&&!/^-?[0-9]{1,19}$/.test(member.change.columnDefault.integerValue))
     : member.change.dropColumn===true ? !/^[a-f0-9]{64}$/.test(member.destination.dropBeforeHash||'')
     : member.destination.varcharBeforeHash
     ? !/^[a-f0-9]{64}$/.test(member.destination.varcharBeforeHash)||!Number.isSafeInteger(member.change.width)||member.change.width<1
     : !Number.isSafeInteger(member.destination.constantRows?.count)))))throw new Error(t('mysqlDdlPlanChanged'));
   if(gauss&&(!plan.checkpointBefore||!plan.checkpointAfter||!gaussBatch&&(!plan.change?.schema||!plan.change.table||!plan.change.column||!Number.isSafeInteger(plan.change.width)
      ||!Number.isSafeInteger(plan.rows?.count))))
    throw new Error(t('mysqlDdlPlanChanged'));
   if(oracle&&(!/^[1-9][0-9]{0,19}$/.test(plan.eventScn)||!/^[1-9][0-9]{0,19}$/.test(plan.closedScn)
       ||BigInt(plan.eventScn)>BigInt(plan.closedScn)))throw new Error(t('mysqlDdlPlanChanged'));
   const destinations=text('ul');
   if(truncate&&relations.length===1){
    for(const id of Object.keys(cuts[0].destinations))destinations.append(text('li',id));
   }else if(truncate){
    for(const [i,relation] of relations.entries()){
     const table=relation.recordedNamespace+'.'+relation.recordedRelation;
     destinations.append(text('li',table+' · '+Object.keys(cuts[i].destinations).join(', ')));
    }
   }else if(gaussBatch){
    for(const {change,destination} of gaussBatch){
     const value=change.columnDefault?.integerValue;
     const operation=change.columnDefault?(value==null?t('gaussDdlDropDefault'):t('gaussDdlSetDefault')+' '+value)
      :change.dropColumn===true?t('gaussDdlDropColumn')
      :destination.varcharBeforeHash?t('gaussDdlWidenVarchar')+' VARCHAR('+change.width+')'
      :'BIGINT NOT NULL DEFAULT '+change.defaultInteger;
     const rows=destination.constantRows?' · '+t('gaussDdlBackfill')+' '+destination.constantRows.count:'';
     destinations.append(text('li',change.schema+'.'+change.table+' · '+change.column+' '+operation+' → '+destination.relation+rows));
    }
   }else{
    for(const [id,target] of Object.entries(plan.destinations)){
     const projection=target.index?' · '+t(target.index.unique?'mysqlDdlUnique':'mysqlDdlOrdinary')+' '+target.index.targetName+(target.renamedIndex?' → '+target.renamedIndex.targetName:''):'';
     destinations.append(text('li',id+' · '+target.relation+projection));
    }
   }
   const gaussType=gauss&&!gaussBatch?(plan.change.width?'VARCHAR('+plan.change.width+')':plan.change.nullableType?.toUpperCase()):'';
   const change=truncate?'TRUNCATE':oracle?plan.column+' '+oracleColumnType(plan):gaussBatch?t('gaussDdlBatchTitle'):gauss?plan.change.column+' '+gaussType+(plan.change.nullableType?' NULL':' NOT NULL'):plan.index?t(plan.index.renameTo?'mysqlDdlIndexRename':plan.index.drop?'mysqlDdlIndexDrop':'mysqlDdlIndexAdd')+' · '
    +t(plan.index.sourceUnique?'mysqlDdlUnique':'mysqlDdlOrdinary')+' '+plan.index.name
    +(plan.index.renameTo?' → '+plan.index.renameTo:'')+' ('+plan.index.columns.join(', ')+')'
    :plan.column+' '+plan.mysqlType;
   const agree=document.createElement('input'),label=text('label');
   const apply=text('button',t(truncate?'postgresTruncateApprove':oracle?'oracleColumnApply':gauss?'gaussDdlApply':'mysqlDdlApply'),'primary');
   agree.type='checkbox';
   label.append(agree,document.createTextNode(t(truncate?'postgresTruncateConfirm':oracle?'oracleColumnConfirm':gauss?'gaussDdlConfirm':'mysqlDdlConfirm')));
   apply.disabled=true;
   agree.onchange=()=>{apply.disabled=!agree.checked;};
   const uuid=requestId().slice(3).replace(/^(.{8})(.{4})(.{4})(.{4})(.{12})$/,'$1-$2-$3-$4-$5');
   apply.onclick=async()=>{
    if(!agree.checked)return;
    apply.disabled=true;agree.disabled=true;
    try{
     await api(endpoint+(truncate?'approve':'apply'),{method:'POST',headers:{...headers,'X-Request-ID':uuid},
      body:JSON.stringify({...scope,approvedSha256:sha256})});
     if(captureRecoveryDialog===dialog)closeCaptureRecovery();
     notify(t('accepted'));await refresh();
    }catch(error){if(captureRecoveryDialog===dialog){notify(error.message);agree.disabled=false;apply.disabled=!agree.checked;}}
   };
   const title=truncate
    ?(relations.length===1?relations[0].recordedNamespace+'.'+relations[0].recordedRelation+' · ':'')+change
    :gaussBatch?change:(gauss?plan.change.schema+'.'+plan.change.table:(oracle?plan.owner:plan.database)+'.'+plan.table)+' · '+change;
   const position=truncate?'LSN '+plan.event.transactionFinalLsn
    :oracle?'SCN '+plan.eventScn+' · '+t('oracleClosedScn')+' '+plan.closedScn:gauss?'LSN '+plan.checkpointBefore+' → '+plan.checkpointAfter:plan.sourceGtid;
   details.replaceChildren(text('p',title),text('p',position),destinations,text('code',sha256),label,apply);
   if(gauss&&!gaussBatch){
    details.insertBefore(text('p',t('gaussDdlBackfill')+' · '+plan.rows.count),destinations);
    if(plan.change.formerConstraint)details.insertBefore(text('p',t('gaussDdlFormerConstraint')+' · '+plan.change.formerConstraint),destinations);
   }
   if(commitInProgress)details.prepend(text('p',t(gauss?'gaussDdlPending':'mysqlDdlPending'),'warning'));
  }catch(error){
   if(captureRecoveryDialog===dialog){details.replaceChildren(text('p',error.message,'warning'));review.disabled=false;}
  }
 };
 content.append(section);
}
async function openCaptureRecovery(task){
 closeCaptureRecovery();
 const dialog=text('dialog','','failure-review-dialog'),content=text('section'),close=text('button',t('closeFailureEvidence'));
 captureRecoveryDialog=dialog;dialog.setAttribute('aria-label',t('reviewSource'));
 close.onclick=()=>closeCaptureRecovery();
 dialog.addEventListener('cancel',event=>{event.preventDefault();closeCaptureRecovery();});
 layoutDialog(dialog,text('h2',t('reviewSource')),close,[content]);
 content.append(text('p',t('pending')));document.body.append(dialog);showManagedDialog(dialog);
 try{
  const report=await api('/tasks/'+encodeURIComponent(task.id)+'/capture-recovery');
  const steps=text('ul');
  for(const action of report.actions)steps.append(text('li',t(action)));
  content.replaceChildren(text('p',t('UNPROVEN_SOURCE_RANGE')),
   text('p',t('sourceAdmission')+' · '+explain(report.sourceAdmission)),
   text('p',t('affectedSubscriptions')+' · '+report.affectedSubscriptions.join(', ')));
  if(report.gaussInitialSlot)appendGaussLsnSlotCheck(content,report.gaussInitialSlot);
  const cnRecovery=gaussCnRecoveryDetails(report);
  if(cnRecovery)content.append(cnRecovery);
  else if(report.phase==='SOURCE_CONNECT')content.append(sourceConnectionObservation(report));
  if(report.gaussBlockedSourceTable)content.append(text('p',
   report.gaussBlockedSourceTable.table+' · '+explain(report.gaussBlockedSourceTable.code),'callout warning'));
  if(report.gaussBlockedSourceColumn){
   const blocked=report.gaussBlockedSourceColumn,section=text('section','','callout warning');
   section.append(text('strong',t(blocked.legacy?'diagnosticsOriginalColumnFailure':'diagnosticsSourceColumn')),
    text('p',explain(blocked.code)));
   appendDiagnosticSourceColumn(section,blocked.detail);
   content.append(section);
  }
  if(report.gaussSourceCatalogRechecked)content.append(text('p',t('diagnosticsSourceCatalogRechecked'),'callout'));
  showSourceSchemaDrift(content,report.schemaDrift);
  showMysqlQueryEvent(content,report.blockedMysqlQueryEvent);
  showOracleArchiveEvent(content,report.blockedArchiveEvent,report.blockedArchiveOperation);
  if(report.blockedGaussDdl||report.blockedGaussDdlUnavailable){
   const section=text('section','','callout'),ddl=report.blockedGaussDdl;
   section.append(text('h3',t('gaussDdlBoundary')));
   if(ddl){
    const statements=text('ul');
    for(const item of ddl.examples)statements.append(text('li',item.format+' · '+item.operation+' '+item.kind));
    section.append(text('p','LSN '+ddl.commitLsn+' · '+t('gaussDdlStatements')+' '+ddl.statements
     +(ddl.mixed?' · '+t('gaussDdlMixed'):'')),statements);
   }else{
    section.append(text('p',t('gaussDdlBoundaryUnavailable')));
    if(report.blockedGaussDdlCode)section.append(text('p',explain(report.blockedGaussDdlCode)));
   }
   content.append(section);
  }
  showPostgresRelationEvent(content,report.blockedRelationEvent,report.blockedRelationCatalog);
  showPostgresTruncateEvent(content,report.blockedTruncateEvent,report.blockedTruncateCatalog);
  if(report.gaussDdlPolicy)content.append(text('p',t('gaussDdlPolicy')+' · '+
   t(report.gaussDdlPolicy==='REVIEW'?'gaussDdlPolicyReview':'gaussDdlPolicyAuto'),'subtle'));
  showDdlApproval(content,dialog,task,report);
  const boundary=report.nextTransactionHeaders;
  if(boundary?.scope==='BINLOG_HEADERS_ONLY'){
   const evidence=text('section','','callout');
   evidence.append(text('strong',t('decodeBoundary')),text('p',t('decodeBoundaryScope')),
    text('p',boundary.transactionId),text('p',`${boundary.logFile} · ${boundary.startOffset}–${boundary.endOffset}`),
    text('p',boundary.tables.join(', ')));
   if(can('TASK_CONFIG')&&task.captureLeaseState!=='CLAIMED'&&Number.isSafeInteger(report.errorGeneration)
      &&report.errorGeneration>=0&&/^[a-f0-9]{64}$/.test(boundary.boundaryHash||'')){
    const retain=text('button',t('retainCapture'),'quiet'),request=requestId();
    retain.onclick=async()=>{
     retain.disabled=true;
     try{
      await api('/tasks/'+encodeURIComponent(task.id)+'/actions',{method:'POST',headers:{'Content-Type':'application/json','X-Request-ID':request},
       body:JSON.stringify({action:'CAPTURE_RETAIN',expectedRevision:task.revision,errorCount:report.errorGeneration,boundaryHash:boundary.boundaryHash})});
      closeCaptureRecovery();notify(t('accepted'));await refresh();
     }catch(error){notify(error.message);retain.disabled=false;}
    };
    evidence.append(retain);
   }
   content.append(evidence);
  }
  content.append(steps);
 }catch(error){content.replaceChildren(text('p',error.message,'callout warning'));}
}
function openCaptureExclusion(task,plan){
 closeCaptureRecovery();
 const dialog=text('dialog','','failure-review-dialog'),impact=text('ul'),reason=document.createElement('textarea');
 const agreement=document.createElement('input'),submit=text('button',t('submitCaptureExclusion'),'danger');
 const close=text('button',t('closeFailureEvidence'),'quiet'),request=requestId();
 captureRecoveryDialog=dialog;
 dialog.setAttribute('aria-label',t('reviewCaptureExclusion'));
 for(const [target,tables] of Object.entries(plan.affectedSubscriptions))impact.append(text('li',target+' · '+tables.join(', ')));
 reason.maxLength=1000;
 agreement.type='checkbox';
 const reasonLabel=text('label',t('captureExclusionReason')),agreementLabel=text('label');
 reasonLabel.append(reason);
 agreementLabel.append(agreement,text('span',t('captureExclusionAgreement')));
 const update=()=>{submit.disabled=!agreement.checked||reason.value.trim().length<8;};
 reason.oninput=update;agreement.onchange=update;update();
 close.onclick=()=>closeCaptureRecovery();
 dialog.addEventListener('cancel',event=>{event.preventDefault();closeCaptureRecovery();});
 submit.onclick=async()=>{
  submit.disabled=true;
  try{
   await api('/tasks/'+encodeURIComponent(task.id)+'/actions',{method:'POST',headers:{'Content-Type':'application/json','X-Request-ID':request},
    body:JSON.stringify({action:'CAPTURE_EXCLUDE',expectedRevision:task.revision,errorCount:plan.errorGeneration,
     captureExclusion:{planHash:plan.planHash,archiveSha256:plan.archiveSha256,boundaryHash:plan.boundaryHash,
      acceptDataLoss:agreement.checked,reason:reason.value.trim()}})});
   closeCaptureRecovery();notify(t('accepted'));await refresh();
  }catch(error){notify(error.message);update();}
 };
 const actions=text('div');actions.append(submit);
 layoutDialog(dialog,text('h2',t('reviewCaptureExclusion')),close,
  [text('p',plan.transactionId),text('p',t('captureExclusionImpact')),impact,reasonLabel,agreementLabel],actions);
 document.body.append(dialog);showManagedDialog(dialog);
}
async function openCaptureExclusions(task){
 closeCaptureRecovery();
 const dialog=text('dialog','','failure-review-dialog'),content=text('section');
 const close=text('button',t('closeFailureEvidence'),'quiet');
 captureRecoveryDialog=dialog;dialog.setAttribute('aria-label',t('viewCaptureExclusions'));
 close.onclick=()=>closeCaptureRecovery();
 dialog.addEventListener('cancel',event=>{event.preventDefault();closeCaptureRecovery();});
 layoutDialog(dialog,text('h2',t('viewCaptureExclusions')),close,[content]);
 document.body.append(dialog);showManagedDialog(dialog);
 async function load(after=''){
  content.replaceChildren(text('p',t('pending')));
  try{
   const page=await api('/tasks/'+encodeURIComponent(task.id)+'/capture-exclusions?limit=20'
    +(after?'&after='+encodeURIComponent(after):''));
   if(captureRecoveryDialog!==dialog)return;
   content.replaceChildren();
   for(const gap of page.exclusions){
    const record=text('article','','callout'),impact=text('ul');
    for(const [target,tables] of Object.entries(gap.affectedSubscriptions))impact.append(text('li',target+' · '+tables.join(', ')));
    record.append(text('strong',gap.transactionId),text('p',gap.reason),impact);
    content.append(record);
   }
   if(page.nextCursor){
    const next=text('button',t('captureExclusionsNext'),'quiet');
    next.onclick=()=>load(page.nextCursor);content.append(next);
   }
  }catch(error){if(captureRecoveryDialog===dialog)content.replaceChildren(text('p',error.message,'callout warning'));}
 }
 await load();
}
Object.assign(messages.zh,{
 workerDiagnostics:'诊断记录',diagnosticsRefresh:'刷新记录',diagnosticsClose:'关闭',diagnosticsDownload:'下载诊断日志',
 START_BLOCKED:'启动受阻',WORKER_CAPACITY_WAIT:'等待资源',
 diagnosticsStartBlockedHelp:'控制器已停止自动重试。处理下方提示后，重新检查连接和对象，再启动任务。',
 diagnosticsCapacityHelp:'本节点的 Worker 运行槽位已用完。现有任务释放槽位后，控制器会再次尝试启动。',
 diagnosticsCapacityCounts:'可用 Worker 槽位',
 diagnosticsSchedulingHelp:'启动请求已提交，正在等待控制器调度。可刷新记录查看后续 Worker 事件。',
 diagnosticsRetryAt:'下一次可重试时间',
 diagnosticsRetryHelp:'Worker 启动或运行失败，控制器将在退避结束后重试。请查看下方失败代码。',
 diagnosticsCrashLoopHelp:'多次启动失败，自动重试已停止。请查看失败记录，排除原因后再手动启动。',
 diagnosticsNoWorkerEvents:'当前筛选范围没有 Worker 事件。',
 diagnosticsCapture:'任务与采集',diagnosticsScope:'查看范围',
 diagnosticsTimeline:'任务时间线',diagnosticsSubmitted:'已提交',diagnosticsAccepted:'已受理',
 diagnosticsTaskCreated:'任务已创建',diagnosticsExitCode:'退出码',diagnosticsDetails:'详情',
 diagnosticsRemedy:'处理方法',diagnosticsErrorCode:'错误码',diagnosticsEventId:'事件 ID',
 diagnosticsEventTime:'事件时间（UTC）',diagnosticsOperator:'操作人',diagnosticsDestination:'同步目标',
 diagnosticsCauseUnavailable:'这条记录只保存了故障阶段或状态，具体原因未记录。',
 diagnosticsConnectCheck:'在任务上运行「检查连接与对象」，核对执行节点到源库的网络、源库状态和任务绑定的源端连接。',
 diagnosticsTargetCheck:'检查目标连接、目标对象权限和最近的提交回执。',
 diagnosticsWorkerCheck:'在执行节点检查 Worker 的部署日志和可用资源。',
 diagnosticsRetryReasonUnavailable:'这次重试的具体原因未记录。',
 diagnosticsRetryDelay:'退避时长',
 diagnosticsLeaseCheck:'如果持续重试，请核对任务的执行节点及是否有旧 Worker 仍占用日志租约。',
 diagnosticsPauseCheck:'需要继续同步时，请在任务详情中恢复任务。',
 LOCAL_JOURNAL_CHECKPOINT_DAMAGED:'本地同步日志中的采集断点无法读取。',
 LOCAL_JOURNAL_RECOVERY_UNVERIFIED:'无法同时确认源端复制槽、本地日志和目标回执的恢复边界。请保留日志和专用槽，核对最后一笔已提交事务。',
 diagnostic_JOURNAL_CHECKPOINT_RECOVERED:'已自动恢复采集断点',
 diagnosticsCheckpointRecoveredDetail:'已备份本地日志，并根据源端复制槽和目标回执恢复断点。Worker 将从恢复位置继续采集。',
 JOURNAL_BUSY:'同步日志的执行租约被占用，Worker 会在退避后重新申请。',
 JOURNAL_LEASE_LOST:'Worker 失去了同步日志的执行租约，正在重新申请。',
 PIPELINE_PAUSED:'任务处于持久暂停状态，Worker 正在等待恢复。',
 diagnosticsRestartedDetail:'控制器已启动新的 Worker 进程，后续采集状态会出现在时间线。',
 diagnosticsReadyDetail:'Worker 已完成启动或重连，并进入采集循环。同步进度可在任务详情查看。',
 diagnosticsJournalDetail:'持久日志空间达到限制。检查日志存储容量和目标积压。',
 diagnosticsJournalClearedDetail:'持久日志已恢复接收事务。',
 diagnosticsTargetClearedDetail:'目标的自动重试已结束。',
 diagnosticsReadLog:'读取源端日志',diagnosticsDecodeLog:'解码源端日志',
 diagnosticsReadLogHelp:'检查源端连接及日志保留范围，保留当前采集位点。',
 diagnosticsDecodeLogHelp:'核对源端日志格式和行镜像，保留失败位点以便复核。',
 SOURCE_CONNECTION_UNAVAILABLE:'执行节点与源数据库的连接未能建立或已中断。检查网络、源库主节点和连接入口。',
 SOURCE_CONNECTION_TIMEOUT:'源库连接或连接检查超时。检查执行节点到源库的网络延迟和数据库负载。',
 SOURCE_QUERY_INTERRUPTED:'源数据库取消了连接检查查询。检查数据库语句超时和查询运行时间。',
 SOURCE_CONNECTION_PERMISSION_DENIED:'源端账号缺少连接检查所需权限。使用任务绑定的账号执行检查，并让 DBA 核对被拒绝的对象权限。',
 GAUSSDB_CDC_SLOT_IN_USE:'专用复制槽正在使用。检查是否有另一任务或客户端正在读取同一个槽。',
 GAUSSDB_CDC_SLOT_MISSING:'当前数据库找不到配置的专用复制槽。核对数据库、节点和槽名称。',
 GAUSSDB_CDC_CN_SLOT_INVALID:'协调节点返回的复制槽与采集配置不匹配。核对槽类型、所在数据库和 CSN。',
 GAUSSDB_CDC_CN_SLOT_MISSING:'当前协调节点找不到配置的逻辑复制槽。核对连接入口和槽名称。',
 GAUSSDB_CDC_CN_DISCONNECTED:'与协调节点的复制连接已中断。检查 CN 状态和执行节点的网络。',
 SOURCE_SCHEMA_CHANGED_REQUIRES_PLAN:'源表结构已变化。核对故障表和采集位点，再审阅结构变更方案。',
 GAUSSDB_CDC_TRANSACTION_INVALID:'GaussDB 解码日志中的事务边界或事务 ID 不匹配。请保留专用槽及当前位点，并检查采集恢复诊断。',
 GAUSSDB_SQL_DECODING:'GaussDB SQL 逻辑解码未能完整读取该事务。保留源日志和当前位点，检查解码格式后再恢复。',
 GAUSSDB_CDC_DURABLE_BOUNDARY_MISSING:'专用槽无法读到持久日志所记录的事务边界。请核对槽的保留范围和任务日志。',
 BEFORE_IMAGE_OCCURRENCE_MISSING:'日志中的旧行与已记录的无主键行身份无法匹配。核对全量基线和变更日志。',
 TARGET_PREPARE_ERROR:'准备目标表或回执结构失败。检查目标对象和账号权限。',
 TARGET_WRITE_FAILED:'写入目标失败。检查目标账号权限、约束和提交回执。',
 diagnostic_WORKER_EXITED:'执行进程异常退出',diagnostic_WORKER_START_FAILED:'执行进程启动失败',
 diagnostic_WORKER_RESTARTING:'已自动重启执行进程',
 diagnostic_GAUSS_DDL_OUTSIDE_SCOPE:'已确认结构变更不影响同步范围',
 diagnostic_GAUSS_DDL_REPLAYED:'已自动同步 GaussDB 结构变更',
 diagnostic_GAUSS_DDL_AUTO_BLOCKED:'结构变更校验未通过，已保留断点',
 diagnostic_GAUSS_CN_DN_CHECK_SKIPPED:'已按确认跳过主 DN 槽位权限检查',
 diagnosticsFailureContexts:'近期故障细节',diagnosticsSourceColumn:'源端列',diagnosticsColumnType:'源端数据类型',
 diagnosticsDecodedType:'解码数据类型',diagnosticsTypeOid:'类型 OID',diagnosticsException:'异常与代码位置',
 diagnosticsOriginalColumnFailure:'旧版报错列（按当前目录复核）',
 diagnosticsSourceCatalogRechecked:'使用当前版本只读验证了同步范围内的源表结构。',
 POSTGRESQL_TYPE_UNSUPPORTED:'源表包含当前采集配置无法识别的数据类型。',
 diagnosticsPhaseFilter:'采集故障阶段',diagnosticsEventFilter:'目标事件',diagnosticsAll:'全部',
 diagnosticsSince:'起始时间（可选）',diagnosticsObservedAt:'日志读取时间',
 diagnosticsEmpty:'暂无诊断记录',diagnosticsOlder:'查看更早记录',
 DIAGNOSTICS_CURSOR_EXPIRED:'这页记录已轮换，请重新打开诊断。',
 DIAGNOSTICS_RATE_LIMITED:'该 Agent 的诊断读取繁忙，请等一秒再试。',
 DIAGNOSTICS_TARGET_UNKNOWN:'当前配置中没有这个目标，请刷新任务后重试。',
 diagnostic_CAPTURE_READY:'采集已启动',diagnostic_CAPTURE_FAILURE:'采集失败',diagnostic_RETRY:'准备重试',
 diagnostic_BACKPRESSURE:'日志空间受限',diagnostic_BACKPRESSURE_CLEARED:'日志空间已恢复',
 diagnostic_TARGET_PAUSED:'目标因故障暂停',diagnostic_TARGET_RETRYING:'目标正在重试',
 diagnostic_TARGET_RETRY_CLEARED:'目标重试已结束'
});
Object.assign(messages.en,{
 workerDiagnostics:'Diagnostics',diagnosticsRefresh:'Refresh events',diagnosticsClose:'Close',diagnosticsDownload:'Download diagnostics',
 START_BLOCKED:'Start blocked',WORKER_CAPACITY_WAIT:'Waiting for capacity',
 diagnosticsStartBlockedHelp:'The controller stopped automatic retries. Resolve the issue below, check the connections and objects, then start the task.',
 diagnosticsCapacityHelp:'All local Worker slots are in use. The controller will try to start the pipeline again when a slot becomes available.',
 diagnosticsCapacityCounts:'Available Worker slots',
 diagnosticsSchedulingHelp:'The controller has accepted the start request and is scheduling it. Refresh events to see subsequent Worker activity.',
 diagnosticsRetryAt:'Earliest retry time',
 diagnosticsRetryHelp:'The Worker failed to start or run. The controller retries after the backoff period. See the failure code below.',
 diagnosticsCrashLoopHelp:'Automatic retries stopped after repeated failures. Review the failure events and resolve the cause before starting again.',
 diagnosticsNoWorkerEvents:'There are no Worker events in this view.',
 diagnosticsCapture:'Task and capture',diagnosticsScope:'View events for',
 diagnosticsTimeline:'Task timeline',diagnosticsSubmitted:'Submitted',diagnosticsAccepted:'Accepted',
 diagnosticsTaskCreated:'Pipeline created',diagnosticsExitCode:'Exit code',diagnosticsDetails:'Details',
 diagnosticsRemedy:'What to check',diagnosticsErrorCode:'Error code',diagnosticsEventId:'Event ID',
 diagnosticsEventTime:'Event time (UTC)',diagnosticsOperator:'Actor',diagnosticsDestination:'Destination',
 diagnosticsCauseUnavailable:'This event recorded only a phase or status. A specific cause was not recorded.',
 diagnosticsConnectCheck:'Run Check connections and objects. Verify network access from the execution node, database availability, and the task’s source connection.',
 diagnosticsTargetCheck:'Check the destination connection, object permissions, and latest commit receipt.',
 diagnosticsWorkerCheck:'Check the Worker deployment logs and available resources on the execution node.',
 diagnosticsRetryReasonUnavailable:'This retry did not record a specific cause.',
 diagnosticsRetryDelay:'Backoff duration',
 diagnosticsLeaseCheck:'If retries continue, check the assigned node and whether a previous Worker still holds the journal lease.',
 diagnosticsPauseCheck:'To continue synchronization, resume the task from its details.',
 LOCAL_JOURNAL_CHECKPOINT_DAMAGED:'The capture checkpoint in the local journal could not be read.',
 LOCAL_JOURNAL_RECOVERY_UNVERIFIED:'The source slot, local journal, and destination receipt could not be reconciled. Keep the journal and slot, and verify the last committed transaction.',
 diagnostic_JOURNAL_CHECKPOINT_RECOVERED:'Capture checkpoint recovered automatically',
 diagnosticsCheckpointRecoveredDetail:'The local journal was backed up and the checkpoint was recovered using the source slot and destination receipt. The Worker will resume from the recovered position.',
 JOURNAL_BUSY:'The journal execution lease is held. The Worker will request it again after the backoff.',
 JOURNAL_LEASE_LOST:'The Worker lost the journal execution lease and will request it again.',
 PIPELINE_PAUSED:'The task is durably paused. The Worker is waiting for it to resume.',
 diagnosticsRestartedDetail:'The controller started a new Worker process. Later events show its capture status.',
 diagnosticsReadyDetail:'The Worker started or reconnected and entered the capture loop. Task details show sync progress.',
 diagnosticsJournalDetail:'The journal has reached its storage limit. Check available journal space and destination backlog.',
 diagnosticsJournalClearedDetail:'The journal is accepting transactions again.',
 diagnosticsTargetClearedDetail:'Automatic destination retries have ended.',
 diagnosticsReadLog:'Read source log',diagnosticsDecodeLog:'Decode source log',
 diagnosticsReadLogHelp:'Check source connectivity and log retention. Retain the current capture position.',
 diagnosticsDecodeLogHelp:'Verify the source log format and row images. Retain the failure position for review.',
 SOURCE_CONNECTION_UNAVAILABLE:'The execution node could not establish or lost its connection to the source database. Check the network, primary, and connection endpoint.',
 SOURCE_CONNECTION_TIMEOUT:'The source connection or its readiness check timed out. Check execution-node network latency and source load.',
 SOURCE_QUERY_INTERRUPTED:'The source database cancelled a connection check query. Check statement timeouts and query duration.',
 SOURCE_CONNECTION_PERMISSION_DENIED:'The source account lacks permissions required by the connection check. Repeat the check with the task’s account and ask the DBA to verify the relevant grants.',
 GAUSSDB_CDC_SLOT_IN_USE:'The dedicated replication slot is in use. Check whether another task or client is consuming it.',
 GAUSSDB_CDC_SLOT_MISSING:'The dedicated replication slot is missing from the current database. Check the database, node, and slot name.',
 GAUSSDB_CDC_CN_SLOT_INVALID:'The coordinator returned a slot that does not match the capture configuration. Verify the slot type, database, and CSN.',
 GAUSSDB_CDC_CN_SLOT_MISSING:'The configured logical slot is missing from this coordinator. Check the endpoint and slot name.',
 GAUSSDB_CDC_CN_DISCONNECTED:'The replication connection to the coordinator was interrupted. Check coordinator availability and network access.',
 SOURCE_SCHEMA_CHANGED_REQUIRES_PLAN:'The source table schema changed. Review the affected table, capture position, and schema change plan.',
 GAUSSDB_CDC_TRANSACTION_INVALID:'The transaction boundary or ID did not match in the GaussDB decode stream. Preserve the dedicated slot and current checkpoint, then review capture recovery.',
 GAUSSDB_SQL_DECODING:'GaussDB SQL logical decoding could not read the complete transaction. Retain the source logs and position and check the decoding format before resuming.',
 GAUSSDB_CDC_DURABLE_BOUNDARY_MISSING:'The dedicated slot cannot read the transaction boundary in the durable journal. Check slot retention and the task journal.',
 BEFORE_IMAGE_OCCURRENCE_MISSING:'The old row from the log did not match a recorded keyless row identity. Review the snapshot baseline and change log.',
 TARGET_PREPARE_ERROR:'Preparing destination tables or receipts failed. Check destination objects and account privileges.',
 TARGET_WRITE_FAILED:'Writing to the destination failed. Check grants, constraints, and the commit receipt.',
 diagnostic_WORKER_EXITED:'Worker exited with an error',diagnostic_WORKER_START_FAILED:'Worker could not start',
 diagnostic_WORKER_RESTARTING:'Worker restarted automatically',
 diagnostic_GAUSS_DDL_OUTSIDE_SCOPE:'Schema change is outside the replication scope',
 diagnostic_GAUSS_DDL_REPLAYED:'GaussDB schema change applied automatically',
 diagnostic_GAUSS_DDL_AUTO_BLOCKED:'Schema change verification failed. Checkpoint retained.',
 diagnostic_GAUSS_CN_DN_CHECK_SKIPPED:'Primary DN slot check skipped after risk acceptance',
 diagnosticsFailureContexts:'Recent failure details',diagnosticsSourceColumn:'Source column',diagnosticsColumnType:'Source data type',
 diagnosticsDecodedType:'Decoded data type',diagnosticsTypeOid:'Type OID',diagnosticsException:'Exception and code location',
 diagnosticsOriginalColumnFailure:'Column from the earlier failure (checked against the current catalog)',
 diagnosticsSourceCatalogRechecked:'The current version checked the source table structure with a read-only catalog query.',
 POSTGRESQL_TYPE_UNSUPPORTED:'The source table contains a type that this capture configuration cannot identify.',
 diagnosticsPhaseFilter:'Capture failure phase',diagnosticsEventFilter:'Target event',diagnosticsAll:'All',
 diagnosticsSince:'Start time (optional)',diagnosticsObservedAt:'Log read time',
 diagnosticsEmpty:'No diagnostics recorded',diagnosticsOlder:'Older events',
 DIAGNOSTICS_CURSOR_EXPIRED:'This page has rotated. Reopen diagnostics.',
 DIAGNOSTICS_RATE_LIMITED:'This Agent is busy serving diagnostics. Try again in one second.',
 DIAGNOSTICS_TARGET_UNKNOWN:'This destination is unavailable in the current configuration. Refresh the task and retry.',
 diagnostic_CAPTURE_READY:'Capture started',diagnostic_CAPTURE_FAILURE:'Capture failed',diagnostic_RETRY:'Retry scheduled',
 diagnostic_BACKPRESSURE:'Journal backpressure',diagnostic_BACKPRESSURE_CLEARED:'Journal backpressure cleared',
 diagnostic_TARGET_PAUSED:'Destination paused on failure',diagnostic_TARGET_RETRYING:'Destination retrying',
 diagnostic_TARGET_RETRY_CLEARED:'Destination retry cleared'
});
function diagnosticOperationEntries(task){
 const entries=[];
 if(task.createdAt)entries.push({at:task.createdAt,label:t('diagnosticsTaskCreated'),actor:task.createdBy});
 for(const op of task.operations||[]){
  if(!['CHECK','START','RESUME','STOP','PAUSE','ACCEPT_GAUSS_DN_RISK'].includes(op.action))continue;
  const action=t(op.action.toLowerCase()),at=op.finishedAt||op.createdAt;
  if(op.createdAt&&(op.finishedAt||op.status==='PENDING'))
   entries.push({at:op.createdAt,label:action,state:'diagnosticsSubmitted',actor:op.actorId});
  if(at&&op.status!=='PENDING'){
   const state=op.status==='SUCCEEDED'&&['START_REQUESTED','RESUME_REQUESTED','GAUSSDB_CDC_CN_DN_RISK_ACCEPTED'].includes(op.code)
    ?'diagnosticsAccepted':op.status;
   entries.push({at,label:action,state,code:op.code,actor:op.actorId,owner:op.result?.checkExecution?.nodeId});
  }
 }
 return entries;
}

function diagnosticPhaseLabel(phase,sourceType){
 if(sourceType!=='MYSQL'){
  if(phase==='SOURCE_READ')return t('diagnosticsReadLog');
  if(phase==='SOURCE_DECODE')return t('diagnosticsDecodeLog');
 }
 return t('fault_'+phase);
}
function diagnosticTimeline(events,pipeline,since,nextCursor,owner,task,subscription){
 const entries=events.map(item=>{
  let label=t('diagnostic_'+item.event)+(item.phase?' · '+diagnosticPhaseLabel(item.phase,task.sourceType):'');
  if(item.code==='SOURCE_AUTHENTICATION_FAILED')label+=' · '+t('sourceLoginRejectedTitle');
  if(item.exitCode!==undefined)label+=' · '+t('diagnosticsExitCode')+' '+item.exitCode;
  const state=['CAPTURE_FAILURE','WORKER_EXITED','WORKER_START_FAILED','TARGET_PAUSED','GAUSS_DDL_AUTO_BLOCKED'].includes(item.event)?'FAILED':
   ['RETRY','WORKER_RESTARTING','TARGET_RETRYING'].includes(item.event)?'RETRYING':null;
  return {...item,label,state,owner,subscription,sourceType:task.sourceType};
 });
 if(pipeline){
  const lowerBound=nextCursor&&events.length?Date.parse(events.at(-1).at):-Infinity;
  for(const entry of diagnosticOperationEntries(pipeline)){
   if(Date.parse(entry.at)>=Math.max(lowerBound,since))entries.push(entry);
  }
 }
 return entries.sort((left,right)=>Date.parse(right.at)-Date.parse(left.at));
}

const distributedGaussSourceCode='GAUSSDB_SOURCE_TOPOLOGY_UNQUALIFIED';

function workerStartupNotice(task){
 const state=status(task);
 const failure=task.workerErrorCode||task.status.worker_error_code||task.status.error_code;
 if(state==='START_BLOCKED')return {state,help:'diagnosticsStartBlockedHelp',code:failure||distributedGaussSourceCode};
 if(state==='WORKER_CAPACITY_WAIT')return {state,help:'diagnosticsCapacityHelp',
  detail:t('diagnosticsCapacityCounts')+' · '+task.workerCapacity.available+' / '+task.workerCapacity.limit};
 if(state==='QUEUED')return {state,help:'diagnosticsSchedulingHelp',code:failure||task.problem};
 if(state==='BACKOFF'||state==='CRASH_LOOP')return {state,
  help:state==='BACKOFF'?'diagnosticsRetryHelp':'diagnosticsCrashLoopHelp',code:failure||task.problem,
  detail:task.workerRetryAt?t('diagnosticsRetryAt')+' · '+new Date(task.workerRetryAt).toLocaleString():null};
 return null;
}

function startupNoticeCard(notice){
 const card=text('div','','callout warning diagnostics-startup');
 card.append(text('strong',t(notice.state)),text('p',t(notice.help)));
 if(messages[lang][notice.code])card.append(text('p',t(notice.code)));
 if(notice.detail)card.append(text('p',notice.detail,'subtle'));
 if(notice.code&&notice.code!=='NOT_INITIALIZED')card.append(text('code',notice.code));
 return card;
}

function diagnosticFailureHelp(item){
 if(['JOURNAL_BUSY','JOURNAL_LEASE_LOST'].includes(item.code))return t('diagnosticsLeaseCheck');
 if(item.code==='PIPELINE_PAUSED')return t('diagnosticsPauseCheck');
 if(item.code===gaussSlotAheadCode)return t('diagnosticsGaussRecoverSlot');
 if(item.phase==='SOURCE_CONNECT')return t('diagnosticsConnectCheck');
 if(item.sourceType!=='MYSQL'){
  if(item.phase==='SOURCE_READ')return t('diagnosticsReadLogHelp');
  if(item.phase==='SOURCE_DECODE')return t('diagnosticsDecodeLogHelp');
 }
 if(item.phase)return t('faultHelp_'+item.phase);
 if(item.subscription)return t('diagnosticsTargetCheck');
 if(item.event?.startsWith('WORKER_'))return t('diagnosticsWorkerCheck');
 return null;
}

Object.assign(messages.zh,{
 diagnosticsBoundEndpoint:'当前任务绑定的源端地址',
 diagnosticsEndpointUnavailable:'配置中没有可显示的主机和端口',
 diagnosticsDynamicPort:'实际端口未记录',
 diagnosticsConnectionStep:'失败步骤',
 diagnosticsConnectionHistory:'查询 SQL Server CDC 保留范围',
 diagnosticsConnectionLogin:'建立数据库连接或登录',
 diagnosticsTimedOut:'超时',
 diagnosticsConnectionFailureType:'异常类型',
 diagnosticsMissingSqlState:'该事件的原始记录未保存 SQLSTATE。',
 diagnosticsCheckSourceNow:'现在复查源端',
 diagnosticsCurrentSourceCheck:'当前只读复查',
 diagnosticsCurrentSourceAt:'复查时间',
 diagnosticsCapturedSequence:'任务日志序号',
 diagnosticsOperationCode:'结果代码',
 diagnosticsCaptureInstance:'CDC 捕获实例',
 diagnosticsPreviousLsn:'任务断点 LSN',
 diagnosticsRequiredLsn:'任务下一条所需 LSN',
 diagnosticsMinimumLsn:'当前最早保留 LSN',
 SOURCE_CONNECTION_CHECK_PASSED:'源库登录和 CDC 元数据检查通过。任务尚无保存的采集断点。'
});
Object.assign(messages.en,{
 diagnosticsBoundEndpoint:'Currently configured source endpoint',
 diagnosticsEndpointUnavailable:'No displayable host and port in the configuration',
 diagnosticsDynamicPort:'Effective port was not recorded',
 diagnosticsConnectionStep:'Failed step',
 diagnosticsConnectionHistory:'Query the SQL Server CDC retention range',
 diagnosticsConnectionLogin:'Open the database connection or log in',
 diagnosticsTimedOut:'Timed out',
 diagnosticsConnectionFailureType:'Exception type',
 diagnosticsMissingSqlState:'The original event did not record a SQLSTATE.',
 diagnosticsCheckSourceNow:'Recheck the source',
 diagnosticsCurrentSourceCheck:'Current read-only check',
 diagnosticsCurrentSourceAt:'Checked at',
 diagnosticsCapturedSequence:'Task journal sequence',
 diagnosticsOperationCode:'Result code',
 diagnosticsCaptureInstance:'CDC capture instance',
 diagnosticsPreviousLsn:'Task checkpoint LSN',
 diagnosticsRequiredLsn:'Next required LSN',
 diagnosticsMinimumLsn:'Earliest retained LSN',
 SOURCE_CONNECTION_CHECK_PASSED:'Source login and CDC metadata checks passed. The task has no saved capture checkpoint.'
});

function diagnosticEndpointText(endpoints){
 return (endpoints||[]).map(({host,port,instance})=>
  [host+(instance?' · '+instance:''),port!=null?':'+port:' · '+t('diagnosticsDynamicPort')].join('')).join(' / ');
}

function diagnosticConnectionStep(evidence){
 const frames=(evidence?.causes||[]).flatMap(cause=>cause.frames||[]);
 if(frames.some(frame=>frame.type==='io.github.rivomesh.SqlServerCdcSource'&&frame.method==='requireHistory'))
  return t('diagnosticsConnectionHistory');
 if(frames.some(frame=>frame.type==='io.github.rivomesh.JdbcConnections'&&frame.method==='open'))
  return t('diagnosticsConnectionLogin');
 return null;
}

function diagnosticDriverFacts(evidence,field){
 if(!evidence)return;
 const causes=evidence.causes||[];
 const states=[...new Set(causes.filter(cause=>cause.sqlState).map(cause=>
  cause.sqlState+(cause.vendorCode?(' / '+cause.vendorCode):'')))];
 const types=causes.map(cause=>cause.type).filter(type=>type&&type!=='io.github.rivomesh.cdc.PipelineFailure');
 field('diagnosticsConnectionStep',diagnosticConnectionStep(evidence));
 field('diagnosticsConnectionFailureType',[...new Set(types)].join(' · '),true);
 if(states.length)field('SQLSTATE',states.join(' · '),true);
 const retention=evidence.sqlServerRetention;
 if(retention){
  field('diagnosticsCaptureInstance',retention.table+' · '+retention.captureInstance,true);
  field('diagnosticsPreviousLsn','0x'+retention.checkpointLsn,true);
  field('diagnosticsRequiredLsn','0x'+retention.nextLsn,true);
  field('diagnosticsMinimumLsn','0x'+retention.minimumLsn,true);
 }
}

function diagnosticConnectionStack(evidence){
 const frames=(evidence?.causes||[]).flatMap(cause=>[
  [cause.type,cause.sqlState?'SQLSTATE '+cause.sqlState:null].filter(Boolean).join(' · '),
  ...(cause.frames||[]).map(frame=>[frame.type,frame.method].filter(Boolean).join('.')
   +(frame.line>0?':'+frame.line:''))
 ]).filter(Boolean);
 if(!frames.length)return null;
 const details=text('details'),pre=text('pre');pre.append(text('code',frames.join('\n')));
 details.append(text('summary',t('diagnosticsException')),pre);
 return details;
}

function sourceConnectionObservation(report){
 const section=text('section','','callout diagnostics-current-source'),data=text('dl','','diagnostic-source-column');
 const field=(key,value,asCode=false)=>{
  if(value==null||value==='')return;
  const item=text('dd');item.append(asCode?text('code',value):document.createTextNode(value));
  data.append(text('dt',t(key)),item);
 };
 section.append(text('h3',t('diagnosticsCurrentSourceCheck')),
  text('p',explain(report.sourceAdmission),'diagnostic-reason'));
 field('diagnosticsBoundEndpoint',diagnosticEndpointText(report.sourceEndpoints),true);
 const evidence=report.sourceConnectionCheck;
 if(evidence?.at)field('diagnosticsCurrentSourceAt',new Date(evidence.at).toLocaleString());
 diagnosticDriverFacts(evidence,field);
 if(report.lastCapturedSequence!=null)field('diagnosticsCapturedSequence',report.lastCapturedSequence);
 if(data.children.length)section.append(data);
 const stack=diagnosticConnectionStack(evidence);
 if(stack)section.append(stack);
 return section;
}

function diagnosticRow(item,expanded){
 const row=text('li','','diagnostic-entry'),date=text('time',new Date(item.at).toLocaleString(),'diagnostic-date');
 date.dateTime=item.at;
 if(item.state==='FAILED')row.classList.add('diagnostic-failed');
 if(item.state==='RETRYING')row.classList.add('diagnostic-retrying');
 if(['CAPTURE_READY','JOURNAL_CHECKPOINT_RECOVERED','GAUSS_DDL_OUTSIDE_SCOPE','GAUSS_DDL_REPLAYED'].includes(item.event))row.classList.add('diagnostic-ready');
 const body=text('div','','diagnostic-entry-body'),heading=text('div','','diagnostic-entry-heading');
 heading.append(text('strong',item.label));
 if(item.state)heading.append(badge(item.state));
 body.append(heading);
 const failure=item.state==='FAILED';
 const knownMessage=item.code==='SOURCE_AUTHENTICATION_FAILED'?t('sourceLoginRejected'):messages[lang][item.code];
 const description=knownMessage||(item.code?explain(item.code):failure?t('diagnosticsCauseUnavailable')
  :item.event==='RETRY'?t('diagnosticsRetryReasonUnavailable'):null);
 const sourceConnection=failure&&item.event==='CAPTURE_FAILURE'&&item.phase==='SOURCE_CONNECT';
 const failedStep=sourceConnection?diagnosticConnectionStep(item.connectionEvidence):null;
 const address=sourceConnection?diagnosticEndpointText(item.sourceEndpoints):null;
 const primary=failedStep&&item.code==='SOURCE_CONNECTION_TIMEOUT'?failedStep+' · '+t('diagnosticsTimedOut'):description;
 const summary=[primary,address,item.actor].filter(Boolean).join(' · ');
 if(summary)body.append(text('p',summary,'diagnostic-reason'));
 const eventNotes={
  CAPTURE_READY:'diagnosticsReadyDetail',WORKER_RESTARTING:'diagnosticsRestartedDetail',
  JOURNAL_CHECKPOINT_RECOVERED:'diagnosticsCheckpointRecoveredDetail',
  BACKPRESSURE:'diagnosticsJournalDetail',BACKPRESSURE_CLEARED:'diagnosticsJournalClearedDetail',
  TARGET_RETRY_CLEARED:'diagnosticsTargetClearedDetail'
 };
 const note=eventNotes[item.event];
 const remedy=failure||item.state==='RETRYING'?diagnosticFailureHelp(item):null;
 const details=text('details','','diagnostic-details');
 details.append(text('summary',t('diagnosticsDetails')));
 const data=text('dl');
 const field=(key,value,code=false)=>{
  if(value===undefined||value===null||value==='')return;
  const definition=text('dd');
  definition.append(code?text('code',String(value),'diagnostic-code'):document.createTextNode(value));
  data.append(text('dt',t(key)),definition);
 };
 field('diagnosticsRemedy',remedy);
 field(failure||item.event==='RETRY'?'diagnosticsErrorCode':'diagnosticsOperationCode',item.code,true);
 if(item.retryDelayMillis!=null)field('diagnosticsRetryDelay',
  new Intl.NumberFormat(lang==='zh'?'zh-CN':'en',{style:'unit',unit:'second'}).format(Number(item.retryDelayMillis)/1000));
 field('diagnosticsPhaseFilter',item.phase?diagnosticPhaseLabel(item.phase,item.sourceType):null);
 field('diagnosticsExitCode',item.exitCode);
 field('diagnosticsDestination',item.subscription);
 field('diagnosticsOperator',item.actor);
 field('ownerNode',item.owner);
 field('diagnosticsEventTime',item.at);
 field('diagnosticsEventId',item.id,true);
 if(sourceConnection){
  field('diagnosticsBoundEndpoint',diagnosticEndpointText(item.sourceEndpoints)||t('diagnosticsEndpointUnavailable'),true);
  diagnosticDriverFacts(item.connectionEvidence,field);
  if(item.connectionEvidence?.origin==='LEGACY_TERMINAL_STACK'
   &&!item.connectionEvidence.causes.some(cause=>cause.sqlState))
   details.append(text('p',t('diagnosticsMissingSqlState'),'subtle'));
 }
 if(note)details.append(text('p',t(note)));
 details.append(data);
 if(sourceConnection){
  const stack=diagnosticConnectionStack(item.connectionEvidence);
  if(stack)details.append(stack);
  if(item.recheckSource){
   const run=text('button',t('diagnosticsCheckSourceNow'),'quiet'),output=text('div','','diagnostic-recheck');
   output.setAttribute('aria-live','polite');run.type='button';
   run.onclick=async()=>{
    run.disabled=true;output.replaceChildren(text('p',t('pending')));
    try{output.replaceChildren(sourceConnectionObservation(await item.recheckSource()));}
    catch(error){output.replaceChildren(text('p',error.message,'callout warning'));}
    finally{run.disabled=false;}
   };
   details.append(run,output);
  }
 }
 if(item.id){
  details.open=expanded.has(item.id);
  details.addEventListener('toggle',()=>details.open?expanded.add(item.id):expanded.delete(item.id));
 }
 body.append(details);
 row.append(date,body);
 return row;
}

function appendDiagnosticSourceColumn(root,column){
 const data=text('dl','','diagnostic-source-column');
 const relation=[column.schema,column.table,column.column].filter(Boolean).join('.');
 for(const [key,value] of [['diagnosticsSourceColumn',relation],['diagnosticsColumnType',column.type],
  ['diagnosticsTypeOid',column.oid],['diagnosticsDecodedType',column.decodedType]]){
  if(value){const item=text('dd');item.append(text('code',value));data.append(text('dt',t(key)),item);}
 }
 root.append(data);
}

const gaussSlotAheadCode='GAUSSDB_CDC_SLOT_AHEAD_OF_JOURNAL';
Object.assign(messages.zh,{
 diagnosticsGaussReview:'槽位与复制端口',
 diagnosticsGaussCheck:'重新核对',
 diagnosticsGaussChecking:'正在只读核对主 DN 槽位和 CN 复制端口…',
 diagnosticsGaussUnavailable:'当前无法完成槽位与端口的只读核对。',
 diagnosticsGaussValidation:'主 DN 槽位校验',
 diagnosticsGaussSlotBlocked:'源端槽位已超过任务位点',
 diagnosticsGaussSlot:'专用复制槽',
 diagnosticsGaussStart:'任务配置的初始 CSN',
 diagnosticsGaussJournal:'任务日志的持久 CSN',
 diagnosticsGaussConfirmed:'已确认 CSN',
 diagnosticsGaussNode:'主 DN',
 diagnosticsGaussActive:'槽位占用',
 diagnosticsGaussActiveYes:'使用中',
 diagnosticsGaussActiveNo:'空闲',
 diagnosticsGaussMissing:'未读到',
 diagnosticsGaussAhead:'超过任务要求的 CSN',
 diagnosticsGaussCompare:'位点比较',
 diagnosticsGaussCheckedAt:'只读核对时间',
 diagnosticsGaussOriginalOrder:'这次 Worker 在槽位校验阶段停止，尚未连接 CN 复制端口。',
 diagnosticsGaussRecoverSlot:'请保留现有槽和任务日志，查找仍保留所需位置的日志或专用槽，并核对同步缺口。若日志已无法找回，请重新建立一致的全量基线。直接把起点改成更大的 CSN 可能漏掉变更。',
 diagnosticsGaussReplication:'独立 CN 复制连接探测',
 diagnosticsGaussProbeScope:'从任务执行节点使用任务绑定的账号连接复制端口，并执行 IDENTIFY_SYSTEM。该结果单独记录。',
 diagnosticsGaussProbeTimeout:'复制连接探测超时',
 diagnosticsGaussProbeFailed:'复制连接探测失败',
 diagnosticsGaussProbeVerified:'已验证复制连接及数据库身份',
 diagnosticsGaussProbeRepair:'请从任务执行节点核对复制端口的监听、网络访问和代理映射。SQL 登录通过后仍需单独验证复制端口。'
});
Object.assign(messages.en,{
 diagnosticsGaussReview:'Slot and replication port',
 diagnosticsGaussCheck:'Recheck',
 diagnosticsGaussChecking:'Checking primary DN slots and the CN replication port…',
 diagnosticsGaussUnavailable:'The read-only slot and replication port checks could not be completed.',
 diagnosticsGaussValidation:'Primary DN slot validation',
 diagnosticsGaussSlotBlocked:'Source slot is ahead of the task position',
 diagnosticsGaussSlot:'Dedicated replication slot',
 diagnosticsGaussStart:'Task’s configured initial CSN',
 diagnosticsGaussJournal:'Durable CSN in the task journal',
 diagnosticsGaussConfirmed:'Confirmed CSN',
 diagnosticsGaussNode:'Primary DN',
 diagnosticsGaussActive:'Slot usage',
 diagnosticsGaussActiveYes:'In use',
 diagnosticsGaussActiveNo:'Idle',
 diagnosticsGaussMissing:'Unavailable',
 diagnosticsGaussAhead:'Ahead of the task CSN',
 diagnosticsGaussCompare:'Position comparison',
 diagnosticsGaussCheckedAt:'Read-only check time',
 diagnosticsGaussOriginalOrder:'This Worker stopped at slot validation before opening the CN replication connection.',
 diagnosticsGaussRecoverSlot:'Preserve the existing slot and journal. Look for retained logs or a dedicated slot covering the required position, then check for any gap. If the logs cannot be recovered, establish a new consistent snapshot baseline. Starting at a higher CSN can skip changes.',
 diagnosticsGaussReplication:'Independent CN replication connection probe',
 diagnosticsGaussProbeScope:'The execution node connects to the replication port as the task login and runs IDENTIFY_SYSTEM. This result is recorded separately.',
 diagnosticsGaussProbeTimeout:'Replication connection probe timed out',
 diagnosticsGaussProbeFailed:'Replication connection probe failed',
 diagnosticsGaussProbeVerified:'Replication connection and database identity verified',
 diagnosticsGaussProbeRepair:'Check the replication port listener, network access and proxy mapping from the execution node. The replication port must be checked independently of the SQL login.'
});

function appendGaussPosition(root,position){
 const data=text('dl','','diagnostic-source-column');
 const required=position.configuredStart?'diagnosticsGaussStart':'diagnosticsGaussJournal';
 for(const [key,value] of [['diagnosticsGaussSlot',position.slot],[required,position.requiredCsn],
  ['diagnosticsGaussNode',position.node],['diagnosticsGaussConfirmed',position.confirmedCsn]]){
  if(value!=null){
   const item=text('dd');item.append(text('code',value));data.append(text('dt',t(key)),item);
  }
 }
 root.append(data);
}

function gaussCnRecoveryDetails(report){
 const evidence=report.gaussCnRecovery,unavailable=report.gaussCnRecoveryUnavailable;
 if(!evidence&&!unavailable)return null;
 const section=text('section','','callout diagnostics-gauss-evidence');
 if(!evidence){
  section.append(text('p',t('diagnosticsGaussUnavailable')),
   text('p',explain(unavailable)));
  return section;
 }
 const {primaries,replication}=evidence;
 section.append(text('p',t('diagnosticsGaussCheckedAt')+' · '+new Date(evidence.observedAt).toLocaleString(),'subtle'),
  text('h3',t('diagnosticsGaussValidation')+' · '+primaries.nodes.length+' / '+primaries.expectedNodes));
 appendGaussPosition(section,evidence);
 if(primaries.code)section.append(text('p',explain(primaries.code)
  +(primaries.sqlState?' · SQLSTATE '+primaries.sqlState:'')));
 if(primaries.nodes.length){
  const table=text('table'),head=text('thead'),columns=text('tr'),body=text('tbody');
  for(const name of [t('diagnosticsGaussNode'),t('diagnosticsGaussConfirmed'),t('diagnosticsGaussActive'),
   'restart_lsn',t('diagnosticsGaussCompare')]){
   const column=text('th',name);column.scope='col';columns.append(column);
  }
  head.append(columns);table.append(head,body);
  for(const node of primaries.nodes){
   const row=text('tr');
   const active=node.active==null?'diagnosticsGaussMissing':node.active?'diagnosticsGaussActiveYes':'diagnosticsGaussActiveNo';
   for(const value of [node.node,node.confirmedCsn??t('diagnosticsGaussMissing'),t(active),
    node.restartLsn??t('diagnosticsGaussMissing'),node.ahead?t('diagnosticsGaussAhead'):'—'])row.append(text('td',value));
   if(node.ahead)row.classList.add('gauss-slot-ahead');
   body.append(row);
  }
  const overflow=text('div','','diagnostics-gauss-table');overflow.append(table);section.append(overflow);
 }
 section.append(text('p',t('diagnosticsGaussRecoverSlot')),
  text('h3',t('diagnosticsGaussReplication')+' · '+replication.port),text('p',t('diagnosticsGaussProbeScope'),'subtle'));
 const state=replication.state==='VERIFIED'?'diagnosticsGaussProbeVerified'
  :replication.state==='TIMEOUT'?'diagnosticsGaussProbeTimeout':'diagnosticsGaussProbeFailed';
 section.append(text('p',[t(state),replication.sqlState?'SQLSTATE '+replication.sqlState:null,
  replication.code].filter(Boolean).join(' · '),'diagnostics-probe-result'));
 if(replication.state!=='VERIFIED')section.append(text('p',t('diagnosticsGaussProbeRepair')));
 return section;
}

function diagnosticFailureContexts(contexts,sourceType){
 const section=text('section','','callout diagnostics-failure-contexts');
 section.append(text('h3',t('diagnosticsFailureContexts')));
 for(const [index,item] of contexts.entries()){
  const details=text('details','','diagnostic-details');
  details.open=index===0;
  const phase=item.code===gaussSlotAheadCode&&sourceType==='GAUSSDB'&&item.gaussSlotPosition
   ?t('diagnosticsGaussValidation')
   :messages[lang]['fault_'+item.phase]?diagnosticPhaseLabel(item.phase,sourceType):item.phase;
  details.append(text('summary',[new Date(item.at).toLocaleString(),phase,item.code].filter(Boolean).join(' · ')));
  if(item.code&&messages[lang][item.code])details.append(text('p',t(item.code)));
  if(item.sourceColumn)appendDiagnosticSourceColumn(details,item.sourceColumn);
  else if(item.sourceTable)details.append(text('p',item.sourceTable));
  if(item.gaussSlotPosition)appendGaussPosition(details,item.gaussSlotPosition);
  const sqlStates=[...new Set((item.causes||[]).map(cause=>cause.sqlState).filter(Boolean))];
  if(sqlStates.length)details.append(text('p',sqlStates.map(state=>'SQLSTATE '+state).join(' · '),'diagnostics-probe-result'));
  const frames=(item.causes||[]).flatMap(cause=>[
   [cause.type,cause.sqlState?'SQLSTATE '+cause.sqlState:null,cause.vendorCode!==undefined?'#'+cause.vendorCode:null].filter(Boolean).join(' · '),
   ...(cause.frames||[]).map(frame=>[frame.type,frame.method].filter(Boolean).join('.')+(frame.line>0?':'+frame.line:''))
  ]).filter(Boolean);
  if(frames.length){
   const stack=text('details'),output=text('pre');
   output.append(text('code',frames.join('\n')));
   stack.append(text('summary',t('diagnosticsException')),output);details.append(stack);
  }
  section.append(details);
 }
 return section;
}

let workerDiagnosticsDialog;
function closeWorkerDiagnostics(){
 if(!workerDiagnosticsDialog)return;
 const dialog=workerDiagnosticsDialog;workerDiagnosticsDialog=null;
 dialog.close();dialog.remove();
}
function openWorkerDiagnostics(task){
 closeWorkerDiagnostics();
 const dialog=text('dialog','','failure-review-dialog worker-diagnostics'),content=text('section'),close=text('button',t('diagnosticsClose'));
 const summary=text('div','','diagnostics-summary');
 const currentTask=latest?.tasks.find(item=>item.id===task.id)||task;
 const showCnReview=currentTask.statusAvailable&&currentTask.sourceType==='GAUSSDB'&&
  currentTask.status?.error_code===gaussSlotAheadCode&&currentTask.status?.error_stage==='SOURCE_CONNECT';
 const gaussReview=text('section','','diagnostics-gauss-review'),gaussResult=text('div');
 const gaussCheck=text('button',t('diagnosticsGaussCheck'),'quiet');
 gaussCheck.type='button';
 gaussReview.append(text('h3',t('diagnosticsGaussReview')),gaussResult,gaussCheck);
 gaussResult.setAttribute('aria-live','polite');
 async function checkCnRecovery(){
  gaussCheck.disabled=true;
  gaussResult.replaceChildren(text('p',t('diagnosticsGaussChecking')));
  try{
   const report=await api('/tasks/'+encodeURIComponent(task.id)+'/capture-recovery');
   if(workerDiagnosticsDialog!==dialog)return;
   const details=gaussCnRecoveryDetails(report);
   gaussResult.replaceChildren(details??text('p',t('diagnosticsGaussUnavailable')));
   if(report.failureCode===gaussSlotAheadCode&&(report.gaussCnRecovery||report.gaussCnRecoveryUnavailable))
    gaussResult.prepend(text('p',t('diagnosticsGaussOriginalOrder')));
  }catch(error){
   if(workerDiagnosticsDialog===dialog)gaussResult.replaceChildren(text('p',error.message,'callout warning'));
  }finally{gaussCheck.disabled=false;}
 }
 gaussCheck.onclick=checkCnRecovery;
 const title=t('workerDiagnostics')+' · '+task.id;
 const scope=text('select'),source=text('option',t('diagnosticsCapture'));
 let requestSequence=0,loadedEvents=[],failureContexts=[],sourceEndpoints=[],sourceConnectionFailures={};
 const expanded=new Set();
 source.value='';scope.append(source);
 for(const destination of task.destinations||[]){
  const option=text('option',destination.id);option.value=destination.id;scope.append(option);
 }
 workerDiagnosticsDialog=dialog;
 dialog.setAttribute('aria-label',title);
 close.onclick=closeWorkerDiagnostics;
 dialog.addEventListener('cancel',event=>{event.preventDefault();closeWorkerDiagnostics();});
 const filters=text('div','','diagnostic-filters');
 if(scope.options.length>1){
  const label=text('label');label.append(text('span',t('diagnosticsScope')),scope);filters.append(label);
 }
 const category=text('select'),categoryCaption=text('span'),categoryLabel=text('label'),
  since=text('input'),sinceLabel=text('label');
 category.dataset.diagnosticCategory='';since.dataset.diagnosticSince='';since.type='datetime-local';
 categoryLabel.append(categoryCaption,category);
 sinceLabel.append(text('span',t('diagnosticsSince')),since);
 const refreshLog=text('button',t('diagnosticsRefresh'),'quiet');
 refreshLog.type='button';refreshLog.onclick=()=>load();
 filters.append(categoryLabel,sinceLabel,refreshLog);
 const exportActions=text('div'),download=text('button',t('diagnosticsDownload'),'quiet');
 const downloadError=text('p','','callout warning');downloadError.hidden=true;downloadError.setAttribute('role','alert');
 download.type='button';
 download.onclick=async()=>{
  download.disabled=true;downloadError.hidden=true;
  try{
   const bundle=await api('/tasks/'+encodeURIComponent(task.id)+'/diagnostic-bundle');
   if(workerDiagnosticsDialog!==dialog)return;
   const url=URL.createObjectURL(new Blob([JSON.stringify(bundle,null,2)+'\n'],{type:'application/json'}));
   const link=text('a');link.href=url;link.download='rivomesh-'+task.id+'-diagnostics.json';link.click();
   setTimeout(()=>URL.revokeObjectURL(url),0);
  }catch(error){downloadError.textContent=error.message;downloadError.hidden=false;}
  finally{download.disabled=false;}
 };
 exportActions.append(download);
 function updateCategories(){
  const target=Boolean(scope.value);
  categoryCaption.textContent=t(target?'diagnosticsEventFilter':'diagnosticsPhaseFilter');
  const all=text('option',t('diagnosticsAll'));all.value='';category.replaceChildren(all);
  const categories=target?['TARGET_PAUSED','TARGET_RETRYING','TARGET_RETRY_CLEARED']:pipelineFaultStages;
  for(const value of categories){
   const option=text('option',target?t('diagnostic_'+value):diagnosticPhaseLabel(value,task.sourceType));
   option.value=value;category.append(option);
  }
 }
 scope.onchange=()=>{updateCategories();load();};
 category.onchange=()=>load();since.onchange=()=>load();
 updateCategories();
 layoutDialog(dialog,text('h2',title),close,[summary,filters,downloadError,...(showCnReview?[gaussReview]:[]),content],exportActions);
 document.body.append(dialog);showManagedDialog(dialog);
 if(showCnReview)checkCnRecovery();
 async function load(cursor=''){
  const sequence=++requestSequence,target=scope.value,categoryValue=category.value,sinceValue=since.value;
  const merged=!target&&!categoryValue;
  const current=latest?.tasks.find(item=>item.id===task.id)||task;
  const notice=workerStartupNotice(current);
  summary.replaceChildren(...(notice?[startupNoticeCard(notice)]:[]));
  summary.hidden=!notice;
  const pipeline=merged?current:null;
  const earliest=sinceValue?Date.parse(sinceValue):-Infinity;
  if(!cursor){loadedEvents=[];failureContexts=[];sourceConnectionFailures={};}
  content.replaceChildren(text('p',t('pending')));
  function draw(events,nextCursor,observedAt,owner,error){
   const entries=diagnosticTimeline(events,pipeline,earliest,nextCursor,owner,current,target);
   const list=text('ol','','diagnostic-timeline');
   const currentFailure=target?null:entries.find(item=>item.event==='CAPTURE_FAILURE'&&item.phase==='SOURCE_CONNECT'
    &&item.code===current.status?.error_code);
   if(currentFailure&&current.statusAvailable&&current.status?.run_state==='ERROR'&&!showCnReview)
    currentFailure.recheckSource=()=>api('/tasks/'+encodeURIComponent(task.id)+'/capture-recovery');
   list.append(...entries.map(item=>diagnosticRow({...item,sourceEndpoints,
    connectionEvidence:sourceConnectionFailures[item.id]},expanded)));
   content.replaceChildren();
   const observed=[owner?t('ownerNode')+' · '+owner:null,
    observedAt?t('diagnosticsObservedAt')+' · '+new Date(observedAt).toLocaleString():null].filter(Boolean);
   if(observed.length)content.append(text('p',observed.join('  /  '),'subtle'));
   if(failureContexts.length)content.append(diagnosticFailureContexts(failureContexts,current.sourceType));
   if(merged)content.append(text('h3',t('diagnosticsTimeline')));
   if(error)content.append(text('p',error.message,'callout warning'));
   else if(!events.length&&entries.length)content.append(text('p',t('diagnosticsNoWorkerEvents'),'subtle'));
   if(entries.length)content.append(list);
   else if(!error)content.append(text('p',t('diagnosticsEmpty')));
   if(nextCursor){
    const more=text('button',t('diagnosticsOlder'),'quiet');
    more.onclick=()=>load(nextCursor);content.append(more);
   }
  }
  try{
   const page=await api('/tasks/'+encodeURIComponent(task.id)+'/diagnostics?limit=20'
    +(target?'&subscriptionId='+encodeURIComponent(target):'')
    +(categoryValue?'&category='+encodeURIComponent(categoryValue):'')
    +(sinceValue?'&since='+encodeURIComponent(new Date(sinceValue).toISOString()):'')
    +(cursor?'&after='+encodeURIComponent(cursor):''));
   if(workerDiagnosticsDialog!==dialog||sequence!==requestSequence)return;
   if(!cursor)failureContexts=page.failureContexts||[];
   sourceEndpoints=page.sourceEndpoints||[];
   Object.assign(sourceConnectionFailures,page.sourceConnectionFailures||{});
   loadedEvents.push(...page.events);
   draw(loadedEvents,page.nextCursor,page.observedAt,page.ownerNodeId);
  }catch(error){
   if(workerDiagnosticsDialog===dialog&&sequence===requestSequence)draw(loadedEvents,cursor,null,null,error);
  }
 }
 load();
}
function workerDiagnosticsButton(task){
 const button=text('button',t('workerDiagnostics'),'quiet');
 button.dataset.workerDiagnostics='';
 button.onclick=()=>openWorkerDiagnostics(task);
 return button;
}
Object.assign(messages.zh,{
 sourceLoginRejectedTitle:'源库拒绝登录',
 sourceLoginRejected:'源库拒绝登录。核对账号状态和密码。更新凭据后先检查连接，再启动任务。',
 sourceConnectHelp:'核对源库地址、账号、密码及执行节点到源库的网络。',
 gaussCnDnPermissionTitle:'GaussDB 主 DN 槽位核对受阻',
 gaussCnDnPermissionHelp:'用任务绑定的源端账号连接同一个 CN 和数据库，执行下方只读 SQL。当 enable_nonsysadmin_execute_direct 为 off 时，请 DBA 核对该账号的 MONADMIN 权限。',
 gaussDnRiskAction:'跳过核对并继续',
 gaussDnRiskTitle:'确认在主 DN 槽位未核对时继续增量',
 gaussDnRiskHelp:'当前账号权限不足，无法确认每个主 DN 的槽位和日志保留范围。从当前位点继续可能漏同步部分分片的事务，系统可能无法发现这些缺口。',
 gaussDnRiskAck:'我了解可能漏同步，仍要继续此任务',
 gaussDnRiskActive:'已接受主 DN 槽位未核对的风险。若核对仍因权限不足，任务会继续尝试增量，同步结果可能有缺口。',
 accept_gauss_dn_risk:'接受主 DN 槽位核对风险',
 GAUSSDB_CDC_CN_DN_RISK_ACCEPTED:'已记录风险确认，Worker 将尝试继续增量。',
 GAUSSDB_CDC_CN_DN_RISK_SCOPE_CHANGED:'任务或失败记录已变化，请刷新后核对最新状态。',
 GAUSSDB_CDC_CN_DN_RISK_CONFIRMATION_REQUIRED:'请明确确认这个任务的漏同步风险。',
 GAUSSDB_CDC_CN_DN_CHECK_UNSUPPORTED:'当前 GaussDB 不支持此主 DN 核对命令。请 DBA 核对版本和 CN 端点。',
 GAUSSDB_CDC_CN_REPLICATION_CONNECTION_UNAVAILABLE:'执行节点无法连接 CN 复制端口。核对任务配置的复制端口以及代理映射和防火墙。未配置时，RivoMesh 使用 CN SQL 端口加 1。',
 gaussRepairSource:'修复源端连接',
 gaussRepairAdmin:'请联系连接管理员为此任务换绑同一源库的采集账号。',
 editSourceCredentials:'更新源库凭据'
});
Object.assign(messages.en,{
 sourceLoginRejectedTitle:'Source sign-in rejected',
 sourceLoginRejected:'The source rejected sign-in. Check the account and password. After saving new credentials, check connectivity before starting the task.',
 sourceConnectHelp:'Check the address, account, password and network access from the executor.',
 gaussCnDnPermissionTitle:'GaussDB primary DN slot check blocked',
 gaussCnDnPermissionHelp:'Run the read-only SQL below on the same CN and database using the task’s source login. If enable_nonsysadmin_execute_direct is off, ask the DBA to review MONADMIN for this login.',
 gaussDnRiskAction:'Skip check and continue',
 gaussDnRiskTitle:'Continue CDC with unverified primary DN slots',
 gaussDnRiskHelp:'The source login cannot verify each primary DN slot and its log retention. Continuing from the current position may miss transactions on some shards, and RivoMesh may be unable to detect those gaps.',
 gaussDnRiskAck:'I accept the risk of missing transactions and want to continue this task',
 gaussDnRiskActive:'Risk acceptance is active. CDC can continue when the primary DN slot check is denied, and the destination may have gaps.',
 accept_gauss_dn_risk:'Accept primary DN slot check risk',
 GAUSSDB_CDC_CN_DN_RISK_ACCEPTED:'Risk acceptance recorded. The Worker will attempt to continue CDC.',
 GAUSSDB_CDC_CN_DN_RISK_SCOPE_CHANGED:'The task or failure changed. Refresh and check its current state.',
 GAUSSDB_CDC_CN_DN_RISK_CONFIRMATION_REQUIRED:'Explicitly accept the risk of missing transactions for this task.',
 GAUSSDB_CDC_CN_DN_CHECK_UNSUPPORTED:'This GaussDB does not support the primary DN check. Ask a DBA to verify the version and CN endpoint.',
 GAUSSDB_CDC_CN_REPLICATION_CONNECTION_UNAVAILABLE:'The Worker cannot connect to the CN replication port. Check the configured port, proxy mapping and firewall. RivoMesh defaults to the CN SQL port plus one.',
 gaussRepairSource:'Repair source connection',
 gaussRepairAdmin:'Ask a connection administrator to bind this pipeline to a capture login on the same source database.',
 editSourceCredentials:'Update source credentials'
});
const gaussCnDnPermissionCode='GAUSSDB_CDC_CN_DN_CHECK_DENIED';
const gaussLsnSlotFaults=new Set(['GAUSSDB_CDC_SLOT_PROFILE_MISMATCH','GAUSSDB_CDC_SLOT_REQUIRES_LSN']);
function appendGaussLsnSlotCheck(root,configured){
 const slot=configured?.slot;
 if(configured){
  root.append(text('p',t('gaussConfiguredLsnSlot')+' · '+[configured.database,slot,configured.startLsn].join(' · '),'subtle'));
 }
 const scope=/^[a-z_][a-z0-9_]{0,62}$/.test(slot||'')?"WHERE slot_name = '"+slot+"';"
  :"WHERE datoid = (SELECT oid FROM pg_catalog.pg_database WHERE datname = pg_catalog.current_database())\nORDER BY slot_name;";
 const details=text('details'),pre=text('pre');
 details.append(text('summary',t('gaussLsnSlotCheckSql')));
 pre.append(text('code',"SELECT slot_name, plugin, slot_type, active, confirmed_csn::text,\n"+
  "       confirmed_flush::text, restart_lsn, datoid::text,\n"+
  "       datoid = (SELECT oid FROM pg_catalog.pg_database\n"+
  "                 WHERE datname = pg_catalog.current_database()) AS in_current_database\n"+
  "FROM pg_catalog.pg_get_replication_slots()\n"+scope));
 details.append(text('p',t('gaussLsnSlotCheckSameLogin'),'subtle'),pre);
 root.append(details);
}
Object.assign(messages.zh,{
 gaussLsnSlotFaultTitle:'GaussDB 复制槽与采集模式不匹配',
 gaussLsnSlotCheckSql:'查看只读槽位核对 SQL',
 gaussLsnSlotCheckSameLogin:'请用任务的源端账号连接同一个主节点和数据库执行。核对插件、槽类型、数据库归属、占用状态和确认位点。',
 gaussConfiguredLsnSlot:'任务配置的数据库、专用复制槽和起点 LSN',
 GAUSSDB_CDC_SLOT_REQUIRES_LSN:'选中的复制槽按 CSN 解码。请让 DBA 为此任务准备输出顺序为 0 的空闲 LSN 槽，并使用新槽的 confirmed_flush 作为初始 LSN。restart_lsn 只表示 WAL 保留起点。',
 GAUSSDB_CDC_SLOT_PROFILE_MISMATCH:'请确认复制槽是当前数据库的本地 mppdb_decoding 逻辑槽。LSN 采集要求 confirmed_csn 为 0 或空，初始 LSN 使用 confirmed_flush。',
 GAUSSDB_CDC_INITIAL_SLOT_READY:'已核对配置的复制槽和初始 LSN。任务尚未写入采集位点。',
 PREPARE_DEDICATED_GAUSS_LSN_SLOT:'由 DBA 在当前源库准备任务专用的空闲 LSN 槽。',
 VERIFY_INITIAL_GAUSS_CAPTURE_CONFIG:'核对同步范围和目标后，从已验证的初始配置启动。'
});
Object.assign(messages.en,{
 gaussLsnSlotFaultTitle:'GaussDB slot does not match the capture mode',
 gaussLsnSlotCheckSql:'Show read-only slot check SQL',
 gaussLsnSlotCheckSameLogin:'Run this on the same primary and database with the task’s source login. Verify the plugin, slot type, database, active state, and confirmed position.',
 gaussConfiguredLsnSlot:'Configured database, dedicated slot and starting LSN',
 GAUSSDB_CDC_SLOT_REQUIRES_LSN:'The selected slot decodes by CSN. Ask the DBA for an idle dedicated LSN slot with output order 0. Use the new slot’s confirmed_flush as the initial LSN. restart_lsn marks the start of retained WAL.',
 GAUSSDB_CDC_SLOT_PROFILE_MISMATCH:'Verify that the slot is a local mppdb_decoding logical slot on this database. LSN capture requires a zero or null confirmed_csn and uses confirmed_flush as the initial LSN.',
 GAUSSDB_CDC_INITIAL_SLOT_READY:'The configured slot and starting LSN were checked. The task has no journaled capture checkpoint yet.',
 PREPARE_DEDICATED_GAUSS_LSN_SLOT:'Ask the DBA to prepare an idle dedicated LSN slot on the current source database.',
 VERIFY_INITIAL_GAUSS_CAPTURE_CONFIG:'Review the scope and destination, then start from the verified initial configuration.'
});
function hasGaussCnDnPermissionFault(task){
 return [task.workerErrorCode,task.status?.error_code,task.status?.worker_error_code].includes(gaussCnDnPermissionCode);
}
function openGaussDnRisk(task){
 gaussDnRiskDialog?.close();
 const scope=task.gaussDnRiskScope,dialog=text('dialog','','gauss-dn-risk-dialog');
 const title=text('h2',t('gaussDnRiskTitle')),close=text('button',t('close'),'quiet');
 const consent=text('input'),label=text('label'),error=text('p','','error'),actions=text('div');
 const proceed=text('button',t('gaussDnRiskAction'),'primary'),operationId=requestId();
 consent.type='checkbox';proceed.disabled=true;proceed.type='button';
 consent.onchange=()=>{proceed.disabled=!consent.checked;};
 label.append(consent,document.createTextNode(t('gaussDnRiskAck')));
 error.setAttribute('role','alert');
 actions.append(proceed);
 title.id='gauss-dn-risk-heading';
 dialog.setAttribute('aria-labelledby',title.id);
 close.onclick=()=>dialog.close();
 dialog.addEventListener('close',()=>{dialog.remove();if(gaussDnRiskDialog===dialog)gaussDnRiskDialog=null;},{once:true});
 layoutDialog(dialog,title,close,[text('p',task.id+' · '+scope.database,'subtle'),
  text('p',scope.slot+' · CSN '+scope.resumeCsn,'subtle'),text('p',t('gaussDnRiskHelp'),'callout warning'),label,error],actions);
 proceed.onclick=async()=>{
  if(!consent.checked||proceed.disabled)return;
  proceed.disabled=true;consent.disabled=true;error.textContent='';
  try{
   await api('/tasks/'+encodeURIComponent(task.id)+'/actions',{method:'POST',
    headers:{'Content-Type':'application/json','X-Request-ID':operationId},
    body:JSON.stringify({action:'ACCEPT_GAUSS_DN_RISK',expectedRevision:task.revision,errorCount:task.status.error_count,
     confirmedTaskId:task.id,acceptUnverifiedDnSlots:true,
     ...(task.ratisRemote&&task.ownerNodeId?{expectedOwnerNodeId:task.ownerNodeId}:{})})});
   dialog.close();notify(t('accepted'));await refresh();
  }catch(failure){if(dialog.open){error.textContent=failure.message;consent.disabled=false;proceed.disabled=false;}}
 };
 document.body.append(dialog);gaussDnRiskDialog=dialog;showManagedDialog(dialog);
}
function renderPipelineFault(root,task){
 if(task.formatVersion!==1)return false;
 const status=task.status||{};
 const dnPermission=hasGaussCnDnPermissionFault(task);
 const stage=dnPermission?'SOURCE_CONNECT':task.workerErrorStage||status.error_stage||status.worker_error_stage;
 if(!pipelineFaultStages.has(stage))return false;
 const code=dnPermission?gaussCnDnPermissionCode:task.workerErrorCode||status.error_code||status.worker_error_code;
 const gaussLsnSlot=task.sourceType==='GAUSSDB'&&gaussLsnSlotFaults.has(code);
 const gaussSlotAhead=task.sourceType==='GAUSSDB'&&code===gaussSlotAheadCode;
 const rejected=stage==='SOURCE_CONNECT'&&code==='SOURCE_AUTHENTICATION_FAILED';
 const help=rejected?'sourceLoginRejected':dnPermission?'gaussCnDnPermissionHelp':gaussLsnSlot||gaussSlotAhead?code
  :stage==='SOURCE_CONNECT'&&['GAUSSDB_DISTRIBUTED_COORDINATOR_REQUIRED','GAUSSDB_CENTRALIZED_SNAPSHOT_PROFILE_UNSUPPORTED',
   'GAUSSDB_CDC_CN_DN_CHECK_UNSUPPORTED','GAUSSDB_CDC_CN_REPLICATION_CONNECTION_UNAVAILABLE'].includes(code)?code
  :stage==='SOURCE_CONNECT'&&task.sourceType&&task.sourceType!=='MYSQL'?'sourceConnectHelp':'faultHelp_'+stage;
 const card=text('section','','callout warning pipeline-failure');
 card.append(text('strong',t(dnPermission?'gaussCnDnPermissionTitle':gaussLsnSlot?'gaussLsnSlotFaultTitle':gaussSlotAhead?'diagnosticsGaussSlotBlocked':'fault_'+stage)),text('p',t(help)));
 if(task.gaussDdlPolicy&&stage==='DDL')card.append(text('p',t('gaussDdlPolicy')+' · '+
  t(task.gaussDdlPolicy==='REVIEW'?'gaussDdlPolicyReview':'gaussDdlPolicyAuto'),'subtle'));
 if(gaussLsnSlot)appendGaussLsnSlotCheck(card);
 if(dnPermission){
  const sql=text('pre');
  sql.append(text('code',"SHOW enable_nonsysadmin_execute_direct;\nEXECUTE DIRECT ON DATANODES 'SELECT pg_catalog.current_setting(''pgxc_node_name'') AS dn';"));
  card.append(sql);
 }
 if(code)card.append(text('span',dnPermission||help===code?code:explain(code),'subtle'));
 if(can('TASK_CONFIG')){
  if(dnPermission&&task.gaussDnRiskScope&&Number.isSafeInteger(status.error_count)
   &&!task.operations?.some(op=>op.status==='PENDING')){
   const proceed=text('button',t('gaussDnRiskAction'),'quiet');
   proceed.type='button';proceed.dataset.gaussDnRisk='';proceed.onclick=()=>openGaussDnRisk(task);card.append(proceed);
  }
  if(task.desired!=='ARCHIVED'&&status.run_state==='ERROR'&&(stage.startsWith('SOURCE_')||['DDL','NORMALIZE'].includes(stage))){
   const review=text('button',t('reviewSource'),'quiet');
   review.onclick=()=>openCaptureRecovery(task);card.append(review);
  }
  if(dnPermission&&task.revision&&window.RivomeshEditor){
   if(can('ACCOUNT_ADMIN')){
    const edit=text('button',t('gaussRepairSource'),'quiet');
    edit.onclick=()=>window.RivomeshEditor.open(task,'source-repair');card.append(edit);
   }else card.append(text('p',t('gaussRepairAdmin'),'subtle'));
  }
  if(rejected&&task.revision&&window.RivomeshEditor){
   const edit=text('button',t('editSourceCredentials'),'quiet');
   edit.onclick=()=>window.RivomeshEditor.open(task);card.append(edit);
  }
  card.append(workerDiagnosticsButton(task));
 }
 root.append(card);
 return true;
}
Object.assign(messages.zh,{
 reviewSource:'检查采集恢复',sourceAdmission:'源位置检查',affectedSubscriptions:'可能受影响的订阅',
 UNPROVEN_SOURCE_RANGE:'尚未证明缺口的事务边界及内容。请保留原始日志和当前断点。',
 SOURCE_CHECKPOINT_AVAILABLE:'合格源仍能读取原断点',
 SOURCE_POSITION_UNAVAILABLE:'尚无持久采集断点',POSTGRESQL_REQUIRED_WAL_UNAVAILABLE:'复制槽或所需 WAL 无法读取',
 SOURCE_REVIEW_REQUIRES_CAPTURE_ERROR:'仅在采集错误暂停后检查',SOURCE_REVIEW_STALE:'检查期间任务已变更，请刷新后重新检查',
 PRESERVE_SOURCE_LOGS:'保留原始日志和故障位置。',RETRY_ORIGINAL_CHECKPOINT:'修复后从原断点重试。',
 REPAIR_CAPTURE_CAUSE:'先处理解码、结构或快照故障。',
 RESTORE_LOGS_OR_SELECT_ELIGIBLE_SOURCE:'恢复所需日志，或切换到持有完整日志的合格源。',
 REVIEW_NEW_BASELINE:'无法恢复日志时，审阅新基线及受影响的订阅。',
 fault_SOURCE_CONNECT:'源库连接',faultHelp_SOURCE_CONNECT:'检查源库地址、认证和可用主库。主库切换后需保留所需 GTID 历史。',
 fault_SOURCE_DISCOVERY:'源表发现',faultHelp_SOURCE_DISCOVERY:'检查数据库映射、表权限和源表结构。',
 fault_SOURCE_READ:'读取 binlog',faultHelp_SOURCE_READ:'确认源端读取连接和 binlog 保留范围。需要时恢复日志或切换到保有历史的合格源。',
 fault_SOURCE_DECODE:'解码 binlog',faultHelp_SOURCE_DECODE:'保留故障日志，检查行镜像及事件兼容性。修复后恢复原采集位置。',
 fault_SOURCE_SNAPSHOT:'读取源快照',faultHelp_SOURCE_SNAPSHOT:'检查源表读权限、快照锁和连接，恢复后从可用分块继续。',
 fault_DDL:'源表结构变更',faultHelp_DDL:'核对源表结构和失败位置，审阅 DDL 处理方案后再恢复。',
 fault_NORMALIZE:'转换源事务',faultHelp_NORMALIZE:'检查历史结构、字段类型和无主键行标识，保留原事务用于复核。',
 fault_JOURNAL_STORAGE:'日志存储',faultHelp_JOURNAL_STORAGE:'检查日志库连接、存储容量与元数据，然后核对最后的采集位置。',
 fault_JOURNAL_ACK:'写入同步确认',faultHelp_JOURNAL_ACK:'核对目标库的提交回执和日志中的确认位置。恢复日志写入后继续核对。'
});
Object.assign(messages.en,{
 reviewSource:'Review capture recovery',sourceAdmission:'Source position check',affectedSubscriptions:'Potentially affected subscriptions',
 UNPROVEN_SOURCE_RANGE:'The gap boundaries and transaction contents remain unverified. Retain the source logs and checkpoint.',
 SOURCE_CHECKPOINT_AVAILABLE:'An eligible source still has the original checkpoint',
 SOURCE_POSITION_UNAVAILABLE:'There is no durable capture checkpoint',POSTGRESQL_REQUIRED_WAL_UNAVAILABLE:'The slot or required WAL is unavailable',
 SOURCE_REVIEW_REQUIRES_CAPTURE_ERROR:'Review requires a capture error',SOURCE_REVIEW_STALE:'The task changed during review. Refresh and try again.',
 PRESERVE_SOURCE_LOGS:'Retain the original logs and failure position.',RETRY_ORIGINAL_CHECKPOINT:'Retry from the original checkpoint after recovery.',
 REPAIR_CAPTURE_CAUSE:'Correct the decoding, schema or snapshot failure first.',
 RESTORE_LOGS_OR_SELECT_ELIGIBLE_SOURCE:'Restore the required logs or select an eligible source with complete history.',
 REVIEW_NEW_BASELINE:'Review a new baseline and affected subscriptions if the logs cannot be recovered.',
 fault_SOURCE_CONNECT:'Source connection',faultHelp_SOURCE_CONNECT:'Check addresses, authentication and primary availability. Preserve the required GTID history during promotion.',
 fault_SOURCE_DISCOVERY:'Source table discovery',faultHelp_SOURCE_DISCOVERY:'Check database mappings, table permissions and source schemas.',
 fault_SOURCE_READ:'Read binlog',faultHelp_SOURCE_READ:'Check the source read session and retained binlog range. Restore logs or choose an eligible source with the required history.',
 fault_SOURCE_DECODE:'Decode binlog',faultHelp_SOURCE_DECODE:'Retain the failing logs and check row images and event support. Resume from the original capture position after correcting the fault.',
 fault_SOURCE_SNAPSHOT:'Read source snapshot',faultHelp_SOURCE_SNAPSHOT:'Check source permissions, snapshot locks and connections. Continue from available chunks after recovery.',
 fault_DDL:'Source schema change',faultHelp_DDL:'Review the source schema, the failing position and the DDL plan before resuming.',
 fault_NORMALIZE:'Normalize source transaction',faultHelp_NORMALIZE:'Check the historical schema, column types and keyless row identities. Retain the original transaction for review.',
 fault_JOURNAL_STORAGE:'Journal storage',faultHelp_JOURNAL_STORAGE:'Check log storage connectivity, capacity and metadata. Verify the latest captured position.',
 fault_JOURNAL_ACK:'Persist delivery acknowledgment',faultHelp_JOURNAL_ACK:'Compare the destination commit receipt with the journal acknowledgment. Restore journal writes and resume reconciliation.'
});
Object.assign(messages.zh,{
 desiredTaskState:'期望状态',captureSequence:'已采集事务序号',executionObservation:'观测状态',
 currentObservation:'当前可用',staleTaskObservation:'观测已过期',noTaskObservation:'暂无观测'
});
Object.assign(messages.en,{
 desiredTaskState:'Desired state',captureSequence:'Captured transaction sequence',executionObservation:'Observation status',
 currentObservation:'Current',staleTaskObservation:'Stale',noTaskObservation:'Unavailable'
});
Object.assign(messages.zh,{
 taskFlow:'数据流',flowCapture:'源采集',flowJournal:'持久日志',flowTargets:'同步目标',
 flowMoving:'进度推进',flowWaiting:'等待进度',flowCaughtUp:'已追平已采集位置',flowBacklog:'有待投递数据',
 flowBlocked:'阻塞',flowRetries:'重试中',flowUnobserved:'暂无最新观测',flowPaused:'已暂停',
 flowStopped:'已停止',flowGaps:'存在数据缺口',flowSequence:'事务序号',
 flowSqlReceipt:'数据库提交',flowBrokerReceipt:'Broker 确认',flowMaterializedReceipt:'物化可见回执',
 flowSnapshot:'全量进度'
});
Object.assign(messages.en,{
 taskFlow:'Data flow',flowCapture:'Source capture',flowJournal:'Durable journal',flowTargets:'Destinations',
 flowMoving:'Progress observed',flowWaiting:'Waiting for progress',flowCaughtUp:'Caught up to capture',flowBacklog:'Delivery backlog',
 flowBlocked:'Blocked',flowRetries:'Retrying',flowUnobserved:'No current observation',flowPaused:'Paused',
 flowStopped:'Stopped',flowGaps:'Data gaps remain',flowSequence:'Transaction sequence',
 flowSqlReceipt:'Database commit',flowBrokerReceipt:'Broker acknowledgment',flowMaterializedReceipt:'Materialization visibility receipt',
 flowSnapshot:'Snapshot progress'
});
let flowObservation=null;

function flowCount(value){
 if(Number.isSafeInteger(value)&&value>=0)return BigInt(value);
 return typeof value==='string'&&/^(0|[1-9][0-9]{0,18})$/.test(value)?BigInt(value):null;
}
function flowAdvanced(current,previous){
 return current.some((value,index)=>value!=null&&previous?.[index]!=null&&value>previous[index]);
}
function flowStage(title,state,receipt,counters,snapshotLabel){
 const stage=text('div','','flow-stage');
 stage.dataset.flowState=state;
 stage.append(text('strong',title),text('span',t(state),'flow-state'));
 if(counters[0]!=null)stage.append(text('span',t(receipt)+' · '+counters[0],'flow-position'));
 if(snapshotLabel&&counters[1]!=null)stage.append(text('span',t('flowSnapshot')+' · '+snapshotLabel,'flow-position'));
 return stage;
}
function renderTaskFlow(body,task){
 const status=task.status,observed=task.statusAvailable===true;
 const identity=JSON.stringify([task.id,status.epoch??null,task.configurationVersion??null]);
 const prior=observed&&flowObservation?.identity===identity?flowObservation:null;
 const capture=[flowCount(status.captured_sequence??status.lastSequence),null];
 const snapshotActive=['SNAPSHOT','TARGET_SNAPSHOT'].includes(status.phase);
 if(snapshotActive&&status.tables?.length)
  capture[1]=status.tables.reduce((total,table)=>total+(flowCount(table.copiedRows)??0n),0n);
 const journal=[flowCount(status.normalized_sequence)??capture[0],flowCount(status.completed_tables)];
 const subscriptions=new Map((status.subscriptions||[]).map(sub=>[sub.id,sub]));
 const destinations=task.destinations?.length?task.destinations:[...subscriptions.keys()].map(id=>({id}));
 const positions=new Map();
 let common='flowWaiting';
 if(!observed)common='flowUnobserved';
 else if(task.desired==='ARCHIVED')common='flowStopped';
 else if(status.run_state==='ERROR'||['ERROR','CRASH_LOOP'].includes(task.workerState))common='flowBlocked';
 else if(task.desired==='PAUSED'||status.run_state==='PAUSED')common='flowPaused';
 else if(task.workerState!=='RUNNING')common='flowStopped';
 const captureState=common==='flowWaiting'&&flowAdvanced(capture,prior?.capture)?'flowMoving':common;
 const journalState=common==='flowWaiting'&&flowAdvanced(journal,prior?.journal)?'flowMoving':common;
 const flow=text('section','','task-flow'),heading=text('h2',t('taskFlow')),grid=text('div','','flow-grid');
 heading.id='task-flow-title';flow.setAttribute('aria-labelledby',heading.id);
 const source=flowStage(t('flowCapture'),captureState,'flowSequence',capture,capture[1]?.toString());
 source.dataset.flowSource='';
 const log=flowStage(t('flowJournal'),journalState,'flowSequence',journal,snapshotActive?journal[1]?.toString():null);
 log.dataset.flowJournal='';log.classList.add('flow-edge');
 const targets=text('div','','flow-targets');
 const expectedSnapshots=flowCount(status.table_count);
 for(const target of destinations){
  const sub=subscriptions.get(target.id);
  const snapshotOnly=sub?.syncMode==='SNAPSHOT_ONLY';
  const acknowledged=snapshotOnly?null:flowCount(sub?.acknowledged);
  const safe=flowCount(sub?.contiguousDeliveredSequence)??acknowledged;
  const usesSnapshot=sub&&(sub.syncMode!=='INCREMENTAL_ONLY'||['MYSQL','POSTGRESQL','SQLSERVER','GAUSS','OPENGAUSS','KINGBASE','GBASE_8A','GBASE_8C','OCEANBASE','DORIS'].includes(target.product));
  const snapshots=snapshotActive&&usesSnapshot?flowCount(status.snapshotAcknowledgments?.[target.id]??0):null;
  const counters=[acknowledged,snapshots];
  positions.set(target.id,[safe,snapshots]);
  let state=common;
  if(observed&&sub?.state==='SNAPSHOT_DONE')state='SNAPSHOT_DONE';
  else if(common==='flowWaiting'&&sub?.state==='PAUSED')state=sub.errorCode?'flowBlocked':'flowPaused';
  else if(common==='flowWaiting'&&sub?.state==='RUNNING'){
   const gaps=flowCount(status.gapsBySubscription?.[target.id]);
   const incomplete=snapshotActive&&usesSnapshot&&(expectedSnapshots==null||snapshots==null||snapshots<expectedSnapshots);
   if(sub.errorCode)state='flowRetries';
   else if(gaps>0n)state='flowGaps';
   else if(flowAdvanced([safe,snapshots],prior?.positions.get(target.id)))state='flowMoving';
   else if(incomplete||acknowledged!=null&&capture[0]!=null&&acknowledged<capture[0])state='flowBacklog';
   else if(status.phase==='STREAMING'&&acknowledged!=null&&capture[0]!=null&&acknowledged>=capture[0])state='flowCaughtUp';
  }
  const receipt=target.consistency==='AT_LEAST_ONCE_EVENTS'?'flowBrokerReceipt'
   :target.consistency==='VERSIONED_MATERIALIZATION'?'flowMaterializedReceipt'
   :target.consistency==='ATOMIC_FILE_PUBLICATION'?'flowFileReceipt':'flowSqlReceipt';
  const stage=flowStage(target.id,state,receipt,counters,snapshotActive&&expectedSnapshots!=null
   &&snapshots!=null?snapshots+' / '+expectedSnapshots:null);
  stage.classList.add('flow-edge');stage.dataset.flowTarget=target.id;targets.append(stage);
 }
 flowObservation=observed?{identity,capture,journal,positions}:null;
 if(!targets.children.length)targets.append(flowStage(t('flowTargets'),common,'flowSqlReceipt',[null,null]));
 grid.append(source,log,targets);flow.append(heading,grid);body.append(flow);
}
Object.assign(messages.zh,{
 indexPreview:'预检索引转换',indexPreviewLimited:'结果已截断。按更小范围预检可查看其余对象。',
 indexPreviewSourceUnavailable:'当前源档案未提供高斯目标索引预检所需的索引目录。',
 indexPreviewGaussDistributed:'分布式 GaussDB 的索引结果基于源目录。真实分布键、索引和回执须在目标环境验收。',
 indexPlan_CREATE_UNIQUE:'保留唯一索引',indexPlan_CREATE:'创建普通索引',indexPlan_DOWNGRADE_UNIQUE:'转成普通索引',
 indexPlan_REPLACE_GSI:'全局索引转成普通索引',indexPlan_REQUIRES_PLAN:'需要人工处理'
});
Object.assign(messages.en,{
 indexPreview:'Index conversion preview',indexPreviewLimited:'The preview is truncated. Check a smaller scope to review the remaining objects.',
 indexPreviewSourceUnavailable:'The source profile does not provide the catalog needed to review Gauss indexes.',
 indexPreviewGaussDistributed:'Distributed GaussDB index plans use the source catalog. Qualify distribution keys, indexes and receipts on the destination.',
 indexPlan_CREATE_UNIQUE:'Preserve unique index',indexPlan_CREATE:'Create ordinary index',indexPlan_DOWNGRADE_UNIQUE:'Convert to ordinary index',
 indexPlan_REPLACE_GSI:'Convert global index to ordinary index',indexPlan_REQUIRES_PLAN:'Manual plan required'
});
Object.assign(messages.zh,{
 gaussNativeTitle:'分布式 GaussDB 目标目录',gaussNativeDistribution:'分布列',
 gaussNativeCoverage:'行标识覆盖',gaussNativeUpdate:'更新分布键',
 gaussNativeIndexes:'已观察到的索引',gaussNativeIndexUnique:'唯一',gaussNativeIndexNonUnique:'非唯一',
 gaussNativeIndexValid:'有效',gaussNativeIndexInvalid:'无效',gaussNativeIndexReady:'已就绪',gaussNativeIndexNotReady:'未就绪',
 gaussNativeEmpty:'未返回匹配的目标表目录记录。',gaussNativeUnconfirmed:'未确认',
 gaussNativeWrite:'生产写入',gaussNativeRecovery:'故障恢复',
 gaussNativeManagementSchema:'管理 Schema',gaussNativeManagementDdl:'管理 Schema 建表权限',
 gaussNativeReceiptDml:'回执读写权限',gaussNativeSchemaDdl:'目标 Schema 建表权限',gaussNativeTableDml:'目标表读写权限',
 gaussNative_GAUSSDB_TARGET_WRITE_UNQUALIFIED:'待实库验收，写入未开放',
 gaussNative_NATIVE_RECOVERY_UNQUALIFIED:'待实库验收',
 gaussNative_DISTRIBUTED_RECEIPT_LAYOUT_UNQUALIFIED:'分布式回执布局待实库验收',
 gaussNative_GRANTS_OBSERVED:'已观察到所需授权',gaussNative_GRANTS_MISSING:'目录显示缺少所需授权',
 gaussNative_GRANTS_UNCONFIRMED:'授权未确认',gaussNative_ROW_SECURITY_UNCONFIRMED:'行级安全策略的影响未确认',
 gaussNative_CATALOG_OBSERVED:'已读取目标目录',
 gaussNative_REVIEW_LIMITED:'已达到目录检查上限',
 gaussNative_ENGINE_MISMATCH:'连接的引擎与配置的分布式 GaussDB 不符。',
 gaussNative_COORDINATOR_UNAVAILABLE:'无法确认分布式协调节点。请检查连接地址和目录权限。',
 gaussNative_CATALOG_UNAVAILABLE:'无法读取目标目录。请检查连接和目录权限。',
 gaussNative_HASH_COLUMNS_OBSERVED:'已观察到哈希分布',
 gaussNative_DISTRIBUTION_RULE_UNCONFIRMED:'分布规则未确认',
 gaussNative_TABLE_NOT_PRESENT:'目录中未找到目标表',
 gaussNative_RELATION_TYPE_UNSUPPORTED:'目标表类型超出本次检查范围',
 gaussNative_CATALOG_AMBIGUOUS:'目标目录结果存在歧义',
 gaussNative_INCLUDES_HASH_COLUMNS:'行标识覆盖所有哈希分布列',
 gaussNative_HASH_COLUMNS_MISSING_FROM_KEY:'行标识缺少部分哈希分布列',
 gaussNative_DISTRIBUTION_KEY_ASSIGNMENT_REQUIRES_NATIVE_PLAN:'涉及更新时需制定目标端方案',
 gaussNative_NOT_EXERCISED:'本次未执行更新',
 gaussNative_ORDINARY:'普通索引',gaussNative_GLOBAL_SECONDARY:'全局二级索引',
 gaussNative_PARTITION_INDEX:'分区索引',gaussNative_UNCONFIRMED:'索引类型未确认'
});
Object.assign(messages.en,{
 gaussNativeTitle:'Distributed GaussDB target catalog',gaussNativeDistribution:'Distribution columns',
 gaussNativeCoverage:'Row identity coverage',gaussNativeUpdate:'Distribution key updates',
 gaussNativeIndexes:'Observed indexes',gaussNativeIndexUnique:'Unique',gaussNativeIndexNonUnique:'Non-unique',
 gaussNativeIndexValid:'Valid',gaussNativeIndexInvalid:'Invalid',gaussNativeIndexReady:'Ready',gaussNativeIndexNotReady:'Not ready',
 gaussNativeEmpty:'The catalog returned no matching target tables.',gaussNativeUnconfirmed:'Unconfirmed',
 gaussNativeWrite:'Production writes',gaussNativeRecovery:'Failure recovery',
 gaussNativeManagementSchema:'Management schema',gaussNativeManagementDdl:'Create tables in the management schema',
 gaussNativeReceiptDml:'Receipt read and write privileges',gaussNativeSchemaDdl:'Create tables in the target schema',
 gaussNativeTableDml:'Target table read and write privileges',
 gaussNative_GAUSSDB_TARGET_WRITE_UNQUALIFIED:'Writes disabled pending native qualification',
 gaussNative_NATIVE_RECOVERY_UNQUALIFIED:'Native qualification pending',
 gaussNative_DISTRIBUTED_RECEIPT_LAYOUT_UNQUALIFIED:'Distributed receipt layout pending native qualification',
 gaussNative_GRANTS_OBSERVED:'Required grants observed',gaussNative_GRANTS_MISSING:'Required grants missing from the catalog',
 gaussNative_GRANTS_UNCONFIRMED:'Grants unconfirmed',gaussNative_ROW_SECURITY_UNCONFIRMED:'Row security effects unconfirmed',
 gaussNative_CATALOG_OBSERVED:'Target catalog observed',
 gaussNative_REVIEW_LIMITED:'Catalog review limit reached',
 gaussNative_ENGINE_MISMATCH:'The endpoint did not match the configured distributed GaussDB engine.',
 gaussNative_COORDINATOR_UNAVAILABLE:'The distributed coordinator could not be confirmed. Check the endpoint and catalog permissions.',
 gaussNative_CATALOG_UNAVAILABLE:'The target catalog could not be read. Check the connection and catalog permissions.',
 gaussNative_HASH_COLUMNS_OBSERVED:'Hash distribution observed',
 gaussNative_DISTRIBUTION_RULE_UNCONFIRMED:'Distribution rule unconfirmed',
 gaussNative_TABLE_NOT_PRESENT:'Target table absent from the catalog',
 gaussNative_RELATION_TYPE_UNSUPPORTED:'Target relation type outside this review’s scope',
 gaussNative_CATALOG_AMBIGUOUS:'Ambiguous target catalog result',
 gaussNative_INCLUDES_HASH_COLUMNS:'Row identity includes every hash distribution column',
 gaussNative_HASH_COLUMNS_MISSING_FROM_KEY:'Row identity omits one or more hash distribution columns',
 gaussNative_DISTRIBUTION_KEY_ASSIGNMENT_REQUIRES_NATIVE_PLAN:'Updates that assign a distribution key need a native plan',
 gaussNative_NOT_EXERCISED:'Update execution untested',
 gaussNative_ORDINARY:'Ordinary index',gaussNative_GLOBAL_SECONDARY:'Global secondary index',
 gaussNative_PARTITION_INDEX:'Partition index',gaussNative_UNCONFIRMED:'Index type unconfirmed'
});
Object.assign(messages.zh,{
 tableRouting:'表级路由',tableRoutingSource:'源库或 Schema',tableRoutingTable:'源表',
 tableRoutingNamespace:'目标库或 Schema',tableRoutingDestination:'目标表',
 hashShardOptions:'按行分片',hashShardKey:'分片键',hashShardCount:'分片数（2–32）',hashShardSchemas:'分片 Schema（按顺序，逗号分隔）',hashShardBucket:'分库余数（可选，从 0 开始）',hashShardBucketInvalid:'分库余数须小于分片数，且分库时不填写分片 Schema。',hashShardSchemasInvalid:'分片 Schema 的数量必须与分片数一致。',hashShardInvalid:'请同时填写分片键和 2 到 32 的整数分片数。',
 HASH_SHARD_PRIMARY_KEY_REQUIRED:'分片键必须属于源表主键。',HASH_SHARD_INTEGER_KEY_REQUIRED:'分片键必须为非空有符号整数。',
 HASH_SHARD_TARGET_ALREADY_EXISTS:'分片目标已存在。请使用新建目标表。',HASH_SHARD_LAYOUT_CHANGED:'分区定义或身份已变化，任务已暂停。',
 addTableRoute:'添加表路由',removeTableRoute:'删除表路由',explicitTablesOnly:'仅同步已列出的表',
 tableRoutePreview:'表路由预检',TABLE_ROUTES_REQUIRED:'请添加至少一条表路由。',
 TABLE_ROUTE_SOURCE_INVALID:'源库或 Schema 必须在当前目标的库级映射中。',
 TABLE_ROUTE_SOURCE_NOT_FOUND:'在源目录中找不到指定的表路由。',
 TABLE_ROUTE_SOURCE_DUPLICATE:'同一目标中的每张源表只能配置一次。',
 TABLE_ROUTE_COLLISION:'多张源表会写入同一个目标表。',
 TABLE_ROUTE_DESTINATION_RESERVED:'路由使用了保留的管理命名空间或表名。'
});
Object.assign(messages.en,{
 tableRouting:'Table routing',tableRoutingSource:'Source database or schema',tableRoutingTable:'Source table',
 tableRoutingNamespace:'Target database or schema',tableRoutingDestination:'Target table',
 hashShardOptions:'Row sharding',hashShardKey:'Shard key',hashShardCount:'Partitions (2–32)',hashShardSchemas:'Partition schemas (comma-separated, in order)',hashShardBucket:'Database bucket (optional, zero-based)',hashShardBucketInvalid:'Use a bucket smaller than the partition count and leave partition schemas blank for database sharding.',hashShardSchemasInvalid:'Enter one schema per partition.',hashShardInvalid:'Enter both a partition key and an integer partition count from 2 to 32.',
 HASH_SHARD_PRIMARY_KEY_REQUIRED:'The partition key must be part of the source primary key.',HASH_SHARD_INTEGER_KEY_REQUIRED:'The partition key must be a non-null signed integer.',
 HASH_SHARD_TARGET_ALREADY_EXISTS:'The partitioned destination already exists. Choose a new destination table.',HASH_SHARD_LAYOUT_CHANGED:'The partition definition or identity changed and the subscription is paused.',
 addTableRoute:'Add table route',removeTableRoute:'Remove table route',explicitTablesOnly:'Sync only the listed tables',
 tableRoutePreview:'Table routing preview',TABLE_ROUTES_REQUIRED:'Add at least one table route.',
 TABLE_ROUTE_SOURCE_INVALID:'The source database or schema must be in this target’s database mappings.',
 TABLE_ROUTE_SOURCE_NOT_FOUND:'A routed table is missing from the source catalog.',
 TABLE_ROUTE_SOURCE_DUPLICATE:'Each source table can appear only once per destination.',
 TABLE_ROUTE_COLLISION:'Multiple source tables resolve to the same destination table.',
 TABLE_ROUTE_DESTINATION_RESERVED:'A route uses a reserved management namespace or table name.'
});
function renderTableRoutes(result){
 if(!Array.isArray(result?.tableRoutes)||!result.tableRoutes.length)return null;
 const details=text('details'),list=text('ul');
 details.append(text('summary',t('tableRoutePreview')));
 for(const route of result.tableRoutes)list.append(text('li',route.target+' · '+tableRouteLabel(route)));
 details.append(list);
 if(result.tableRoutesTruncated)details.append(text('p',t('indexPreviewLimited'),'subtle'));
 return details;
}
function tableRouteLabel(route){
 const relation=route.sourceDatabase+'.'+route.sourceTable+' → '+route.targetNamespace+'.'+route.targetTable;
 if(!route.shardCount)return relation;
 return relation+' · '+route.shardKey+' × '+route.shardCount+(Number.isInteger(route.shardBucket)?' ['+route.shardBucket+']':'');
}
Object.assign(messages.zh,{
 projectionPreview:'同步映射预览',previewWizardProjection:'预检源端、目标与映射',
 projectionPreviewEmpty:'所选范围内没有可预览的同步表。',
 MAPPING_PREVIEW_BUSY:'当前节点正在处理其他映射预览，请稍后重试。',
 MAPPING_PREVIEW_TIMEOUT:'读取源端结构超时，请检查连接后重试。',
 projectionPlanScope:'这里显示计划使用的映射。目标现有结构、建表和写入权限需要单独检查。',
 projectionColumn:'字段',projectionSourceType:'源端类型',projectionTarget:'目标字段',projectionTargetType:'目标类型',
 projectionUnavailable:'待确认',projectionMessageFormat:'消息格式',projectionEventFields:'事件字段',
 projectionChangeFields:'行变更字段',projectionCellFields:'字段值结构',projectionPermissions:'所选对象的权限',
 permissionScope:'此处检查登录角色、目录授权及受支持的语句计划。实际写入和采集请单独验收。',
 permission_CDC:'增量捕获',permission_SOURCE_READ:'源表读取',permission_SOURCE_FENCE:'写入快照边界',permission_TARGET_DDL:'目标建表',
 permission_TARGET_DML:'目标表写入',permission_RECEIPT_DML:'同步回执写入',
 permission_OBSERVED:'已观察授权',permission_BLOCKED:'缺少授权',permission_UNCONFIRMED:'待确认',permission_NOT_ATTEMPTED:'未执行',
 permission_IDENTIFY_SYSTEM_OBSERVED:'复制会话可识别数据库。请单独验证复制槽、日志保留及续传。',
 permission_CDC_PUBLICATION:'逻辑发布范围',permission_CDC_SLOT:'逻辑复制槽',
 permission_POSTGRESQL_PUBLICATION_SCOPE_OBSERVED:'发布配置覆盖所选表和变更类型。',
 permission_POSTGRESQL_RUNTIME_SLOT_NOT_BOUND:'任务启动并建立同步代次后才能确定运行时复制槽。',
 permission_POSTGRESQL_HISTORICAL_START_LINEAGE_CHANGED:'历史起点属于不同的源系统或时间线。请核对源身份。',
 permission_POSTGRESQL_HISTORICAL_SLOT_REQUIRED:'未找到指定的历史逻辑复制槽。请核对槽名和数据库。',
 permission_POSTGRESQL_SLOT_SCOPE_CHANGED:'复制槽的数据库、插件或选项与任务配置不符。',
 permission_POSTGRESQL_REQUIRED_WAL_UNAVAILABLE:'复制槽已失效，或所需 WAL 不再可用。',
 permission_POSTGRESQL_HISTORICAL_START_NOT_RETAINED:'复制槽保留的 WAL 不包含配置的起点。',
 permission_POSTGRESQL_HISTORICAL_START_NOT_CONFIRMED:'配置的历史起点与复制槽确认的 LSN 不一致。',
 permission_POSTGRESQL_SLOT_IN_USE:'复制槽由其他会话使用。核对该会话的归属后重试。',
 permission_POSTGRESQL_HISTORICAL_SLOT_OBSERVED:'复制槽身份与配置一致，数据库目录显示已保留所需起点。',
 permission_MYSQL_BINLOG_NOT_READ:'检查未开启 binlog 消费。可在测试任务中验证采集权限、日志保留和原位点续传。',
 permission_MYSQL_SELECT_PLAN_OBSERVED:'账号获准执行所选列的零行读取。',
 permission_MYSQL_DML_PLANS_OBSERVED:'账号通过读取、插入、更新和删除的语句计划检查。',
 permission_MYSQL_CREATE_NOT_ATTEMPTED:'请单独查验业务库的建表和结构变更授权。',
 permission_MYSQL_RECEIPTS_NOT_ATTEMPTED:'请单独查验管理库的回执权限。',
 permission_MYSQL_PLAN_UNCONFIRMED:'MySQL 未能生成该对象的权限检查结果，请核对表类型、结构和账号。',
 permission_SQLSERVER_CDC_NOT_READ:'此次检查未读取 CDC 变更表。请用测试任务核对捕获和原位点续传。',
 permission_CDC_POSITION:'CDC 位点范围',
 permission_SQLSERVER_CDC_MAXIMUM_LSN_OBSERVED:'数据库报告了 CDC 已处理的上界。请单独确认捕获作业持续推进。',
 permission_SQLSERVER_CDC_MAXIMUM_LSN_UNAVAILABLE:'暂时无法确认 CDC 已处理的上界。请核对数据库 CDC 状态和捕获作业。',
 permission_SQLSERVER_CDC_MINIMUM_LSN_OBSERVED:'该捕获实例的 CDC 保留下界可读。请另行核对任务保存的位点。',
 permission_SQLSERVER_CDC_MINIMUM_LSN_UNAVAILABLE:'暂时无法确认该捕获实例的 CDC 保留下界。',
 permission_SQLSERVER_CDC_GATING_ROLE_MISSING:'采集账号缺少此捕获实例配置的 CDC 角色。',
 permission_REVIEW_SQLSERVER_CDC_GATING_ROLE:'请 DBA 核对捕获实例的 CDC 访问角色及采集账号的成员资格。',
 permission_REVIEW_SQLSERVER_CDC_SELECT:'核对采集账号对已配置 CDC 变更表和 cdc.ddl_history 所需列的 SELECT 权限。',
 permission_REVIEW_SQLSERVER_FENCE_INSERT:'核对采集账号对专用快照边界表所需列的 INSERT 权限。',
 permission_SQLSERVER_CREATE_NOT_ATTEMPTED:'请单独核对 SQL Server 的业务 Schema 和建表授权。',
 permission_SQLSERVER_RECEIPTS_NOT_ATTEMPTED:'请单独核对 SQL Server 管理 Schema 中的回执表授权。',
 permission_SQLSERVER_DATABASE_CREATE_SCHEMA_MISSING:'目标 Schema 尚未创建，数据库也未授予 CREATE SCHEMA。可由 DBA 提前创建。',
 permission_SQLSERVER_DATABASE_CREATE_TABLE_MISSING:'数据库未授予 CREATE TABLE。可由 DBA 提前创建所需表。',
 permission_SQLSERVER_SCHEMA_ALTER_MISSING:'写入账号没有在此 Schema 中创建表所需的 ALTER 权限。',
 permission_SQLSERVER_SCHEMA_CREATE_TABLE_OBSERVED:'已观察到在现有 Schema 创建表所需的 CREATE TABLE 和 ALTER 权限。',
 permission_SQLSERVER_SCHEMA_BOOTSTRAP_OBSERVED:'已观察到创建目标 Schema 和表所需的数据库权限。',
 permission_SQLSERVER_RECEIPT_GRANTS_OBSERVED:'已观察到常规写入流程需要的回执表权限。',
 permission_REVIEW_SQLSERVER_RECEIPT_GRANTS:'请核对同步回执及归属表的读取、插入和相关列的更新授权。',
 permission_ORACLE_LOGMINER_NOT_READ:'此次权限检查未读取 Oracle 归档日志。',
 permission_ORACLE_CREATE_NOT_ATTEMPTED:'请单独核对 Oracle 目标 Schema 的配额和建表授权。',
 permission_ORACLE_RECEIPTS_NOT_ATTEMPTED:'请单独核对 Oracle 管理 Schema 的回执表权限。',
 permission_VERIFY_ORACLE_LOGMINER_AND_RESUME:'用测试任务验证根库账号的 LogMiner 权限、所需归档和原 SCN 续传。',
 permission_REVIEW_ORACLE_SOURCE_FLASHBACK:'核对 PDB 账号对所选对象的 READ 或 SELECT，以及 FLASHBACK 授权。',
 permission_REVIEW_SOURCE_SELECT:'核对采集账号是否能读取选中的每张表和每一列。',
 permission_REVIEW_TARGET_DML:'核对写入账号对对应表及列的读、插入、更新和删除权限。',
 permission_REVIEW_SCHEMA_GRANTS:'请 DBA 核对目标命名空间及对象创建权限。',
 permission_PROVISION_SCHEMA:'请先创建目标命名空间，或授予写入账号创建它的权限。',
 permission_REVIEW_CATALOG:'核对配置中的库、Schema 和对象名称，并确认账号在目录中能看到它。',
 permission_REVIEW_ROW_SECURITY:'使用任务账号验证行级策略允许访问并写入预期的数据范围。',
 permission_VERIFY_SLOT_AND_RESUME:'用测试任务确认复制槽、所需 WAL 和保存位点，再恢复同步。',
 permission_VERIFY_BINLOG_AND_RESUME:'确认账号可读保留的 binlog，并在测试任务中验证从保存位点续传。',
 permission_VERIFY_SQLSERVER_CAPTURE_AND_RESUME:'在测试任务中确认 CDC 捕获作业和日志保留，并核对保存的 LSN。',
 permission_DATABASE_CREATE_GRANTED:'数据库允许连接账号创建 schema。',permission_DATABASE_CREATE_MISSING:'请提前创建目标 schema 或授权创建。',
 permission_SCHEMA_USAGE_CREATE_GRANTED:'schema 允许访问及创建对象。',permission_SCHEMA_USAGE_CREATE_MISSING:'请核对 schema 的 USAGE 和 CREATE 授权。',
 permission_RELATION_MISSING_OR_UNSUPPORTED:'未观察到对应关系。请核对映射、目标是否已创建及对象类型。',
 permission_RELATION_GRANTS_MISSING:'请核对 schema 及对应表的读取或写入授权。',
 permission_RECEIPT_ROW_LOCK_GRANT_MISSING:'请为回执或归属登记授予获取行锁所需的 UPDATE 权限，并保留相应的读取权限。',
 permission_ROW_SECURITY_ENABLED:'表启用了行级安全，需验证登录角色可读或可写的数据范围。',
 permission_ROW_SECURITY_POLICY_PRESENT:'表存在行级安全策略，请核对当前账号实际可读写的数据范围。',
 permission_OCEANBASE_DDL_NOT_ATTEMPTED:'本次检查采用只读计划。请 DBA 核对目标 Schema 的创建和管理权限。',
 permission_OCEANBASE_DML_PLANS_OBSERVED:'已核对现有表的只读查询与写入计划所需的有效权限。',
 permission_OCEANBASE_PLAN_UNCONFIRMED:'暂时无法核对权限计划。请检查租户、账号权限和对象状态。',
 permission_TARGET_LAYOUT:'目标回执布局',
 permission_OCEANBASE_TARGET_LAYOUT_LEGACY:'已观察到旧回执布局。已有任务须沿原回执恢复。',
 permission_OCEANBASE_TARGET_LAYOUT_UNCONFIRMED:'暂时无法读取 OceanBase 的回执目录。',
 permission_OCEANBASE_TARGET_LAYOUT_MIXED:'同一目标使用了两套回执名称。请先核对原回执和归属表。',
 permission_OCEANBASE_TARGET_LAYOUT_OBJECT_INVALID:'回执保留名称被其他类型的对象占用。',
 permission_OCEANBASE_TARGET_LAYOUT_OBJECT_SHAPE_INVALID:'目标回执结构与任务预期不一致。',
 permission_OCEANBASE_TARGET_LAYOUT_RECEIPT_LOST:'已有目标的回执不完整。请核对原管理库。',
 OCEANBASE_TARGET_LAYOUT_REBUILD_REQUIRED:'此管理库保留旧任务回执。为新任务选择独立且干净的管理库和业务目标。',
 GAUSS_LEGACY_TARGET_LAYOUT_MIXED:'目标存在两套回执名称。请保持任务停止并核对原有回执。',
 GAUSS_LEGACY_TARGET_LAYOUT_OBJECT_INVALID:'回执保留位置的对象类型、主键或存储布局不合格。',
 GAUSS_LEGACY_TARGET_LAYOUT_INCOMPLETE:'已有任务的回执或归属不完整。请检查原目标库及其备份。',
 GAUSS_LEGACY_TARGET_LAYOUT_CHANGED:'目标端点或回执对象已变化。请重新核对原任务配置和断点。',
 GAUSS_LEGACY_TARGET_IDENTITY_REQUIRED:'旧回执未匹配当前任务及订阅。新任务请使用独立目标命名空间。',
 GAUSS_LEGACY_TARGET_ENGINE_UNSUPPORTED:'该端点未通过旧 GAUSS 档案支持的引擎检查。请核对连接产品。',
 GAUSS_LEGACY_TARGET_TOPOLOGY_UNCONFIRMED:'该端点未通过旧 GAUSS 档案的单机身份检查。请核对实际部署。',
 DM_TARGET_LAYOUT_REVIEW_REQUIRED:'发现新版达梦回执或归属对象。保持任务停止，核对改名阶段后再恢复。',
 DM_TARGET_LAYOUT_CATALOG_UNAVAILABLE:'无法读取达梦对象目录。检查数据库连接和账号的目录读取权限后重试。',
 permission_RELATION_GRANTS_OBSERVED:'对应 schema 和表列的权限已观察到。',permission_CATALOG_UNAVAILABLE:'暂时无法确认目录权限，请检查连接后重试。'
});
Object.assign(messages.en,{
 projectionPreview:'Synchronization mapping preview',previewWizardProjection:'Check source, destinations and mappings',
 projectionPreviewEmpty:'There are no matching tables to preview.',
 MAPPING_PREVIEW_BUSY:'This node is handling other mapping previews. Try again shortly.',
 MAPPING_PREVIEW_TIMEOUT:'Reading the source structure timed out. Check the connection and try again.',
 projectionPlanScope:'These are the planned mappings. Check the installed target structure, DDL and write privileges separately.',
 projectionColumn:'Field',projectionSourceType:'Source type',projectionTarget:'Destination field',projectionTargetType:'Destination type',
 projectionUnavailable:'Unconfirmed',projectionMessageFormat:'Message format',projectionEventFields:'Event fields',
 projectionChangeFields:'Row-change fields',projectionCellFields:'Cell shape',projectionPermissions:'Privileges for selected objects',
 permissionScope:'This checks the login role, catalog grants and supported statement plans. Verify runtime writes and change capture separately.',
 permission_CDC:'Change capture',permission_SOURCE_READ:'Source table reads',permission_SOURCE_FENCE:'Write snapshot boundary',permission_TARGET_DDL:'Target table creation',
 permission_TARGET_DML:'Target table writes',permission_RECEIPT_DML:'Sync receipt writes',
 permission_OBSERVED:'Grants observed',permission_BLOCKED:'Missing grants',permission_UNCONFIRMED:'Unconfirmed',permission_NOT_ATTEMPTED:'Not exercised',
 permission_IDENTIFY_SYSTEM_OBSERVED:'The replication session identified the database. Verify the slot, log retention and restart separately.',
 permission_CDC_PUBLICATION:'Logical publication scope',permission_CDC_SLOT:'Logical replication slot',
 permission_POSTGRESQL_PUBLICATION_SCOPE_OBSERVED:'The publication covers the selected tables and change types.',
 permission_POSTGRESQL_RUNTIME_SLOT_NOT_BOUND:'The runtime slot can be identified once the task starts and has a journal generation.',
 permission_POSTGRESQL_HISTORICAL_START_LINEAGE_CHANGED:'The historical start belongs to another source system or timeline. Check the source identity.',
 permission_POSTGRESQL_HISTORICAL_SLOT_REQUIRED:'The configured historical slot was missing. Check its name and database.',
 permission_POSTGRESQL_SLOT_SCOPE_CHANGED:'The slot database, plugin or settings differ from this task.',
 permission_POSTGRESQL_REQUIRED_WAL_UNAVAILABLE:'The slot is invalid or its required WAL is no longer available.',
 permission_POSTGRESQL_HISTORICAL_START_NOT_RETAINED:'The slot does not retain WAL back to the configured start.',
 permission_POSTGRESQL_HISTORICAL_START_NOT_CONFIRMED:'The configured historical start differs from the slot’s confirmed LSN.',
 permission_POSTGRESQL_SLOT_IN_USE:'Another session is using the slot. Verify that session’s owner and retry.',
 permission_POSTGRESQL_HISTORICAL_SLOT_OBSERVED:'The slot matches the configuration and the catalog shows the required start is retained.',
 permission_MYSQL_BINLOG_NOT_READ:'Use a test flow to verify capture grants, binlog retention and restart from a saved position.',
 permission_MYSQL_SELECT_PLAN_OBSERVED:'The account passed a zero-row read of the selected columns.',
 permission_MYSQL_DML_PLANS_OBSERVED:'The account passed statement planning for reads, inserts, updates and deletes.',
 permission_MYSQL_CREATE_NOT_ATTEMPTED:'Review privileges for target table creation and structure changes separately.',
 permission_MYSQL_RECEIPTS_NOT_ATTEMPTED:'Review receipt privileges in the management database separately.',
 permission_MYSQL_PLAN_UNCONFIRMED:'MySQL could not verify this plan. Review the table type, structure and account.',
 permission_SQLSERVER_CDC_NOT_READ:'This check did not read CDC change tables. Use a test flow to verify capture and checkpoint recovery.',
 permission_CDC_POSITION:'CDC position range',
 permission_SQLSERVER_CDC_MAXIMUM_LSN_OBSERVED:'The database reported its latest processed CDC position. Verify that the capture job continues to advance.',
 permission_SQLSERVER_CDC_MAXIMUM_LSN_UNAVAILABLE:'The latest processed CDC position could not be confirmed. Check database CDC status and its capture job.',
 permission_SQLSERVER_CDC_MINIMUM_LSN_OBSERVED:'The retention floor is readable for this capture instance. Verify the task’s saved position separately.',
 permission_SQLSERVER_CDC_MINIMUM_LSN_UNAVAILABLE:'The retention floor could not be confirmed for this capture instance.',
 permission_SQLSERVER_CDC_GATING_ROLE_MISSING:'The capture account lacks the CDC access role configured for this capture instance.',
 permission_REVIEW_SQLSERVER_CDC_GATING_ROLE:'Ask the DBA to verify the capture instance’s CDC access role and the capture account’s membership.',
 permission_REVIEW_SQLSERVER_CDC_SELECT:'Review SELECT privileges for the capture account on the required columns in the configured CDC change tables and cdc.ddl_history.',
 permission_REVIEW_SQLSERVER_FENCE_INSERT:'Review INSERT privileges for the capture account on the required columns in the dedicated snapshot boundary table.',
 permission_SQLSERVER_CREATE_NOT_ATTEMPTED:'Review SQL Server business-schema and table creation grants separately.',
 permission_SQLSERVER_RECEIPTS_NOT_ATTEMPTED:'Review receipt-table grants in the SQL Server management schema separately.',
 permission_SQLSERVER_DATABASE_CREATE_SCHEMA_MISSING:'The target schema is absent and the login lacks CREATE SCHEMA. Ask the DBA to provision it.',
 permission_SQLSERVER_DATABASE_CREATE_TABLE_MISSING:'The login lacks CREATE TABLE. Ask the DBA to provision the required tables.',
 permission_SQLSERVER_SCHEMA_ALTER_MISSING:'The writer lacks the ALTER privilege required to create tables in this schema.',
 permission_SQLSERVER_SCHEMA_CREATE_TABLE_OBSERVED:'The CREATE TABLE and ALTER grants needed to create tables in this schema were observed.',
 permission_SQLSERVER_SCHEMA_BOOTSTRAP_OBSERVED:'The database grants needed to create the target schema and tables were observed.',
 permission_SQLSERVER_RECEIPT_GRANTS_OBSERVED:'The receipt grants required by the normal writer were observed.',
 permission_REVIEW_SQLSERVER_RECEIPT_GRANTS:'Verify read and insert access and the required column update permissions on the receipt and ownership tables.',
 permission_ORACLE_LOGMINER_NOT_READ:'This grant check did not read Oracle archived redo.',
 permission_ORACLE_CREATE_NOT_ATTEMPTED:'Review quota and table creation grants in the Oracle destination schema separately.',
 permission_ORACLE_RECEIPTS_NOT_ATTEMPTED:'Review receipt-table privileges in the Oracle management schema separately.',
 permission_VERIFY_ORACLE_LOGMINER_AND_RESUME:'Use a test flow to verify root credentials, required redo and recovery from the original SCN.',
 permission_REVIEW_ORACLE_SOURCE_FLASHBACK:'Review READ or SELECT and FLASHBACK grants for the selected objects under the PDB account.',
 permission_REVIEW_SOURCE_SELECT:'Verify that the capture account can read each selected table and column.',
 permission_REVIEW_TARGET_DML:'Review the writer’s read, insert, update and delete permissions on the corresponding tables and columns.',
 permission_REVIEW_SCHEMA_GRANTS:'Ask the DBA to check access to the destination namespace and the privileges to create objects.',
 permission_PROVISION_SCHEMA:'Provision the destination namespace or grant the writer permission to create it.',
 permission_REVIEW_CATALOG:'Check the configured database, schema and object name, and verify that the account can see it in the catalog.',
 permission_REVIEW_ROW_SECURITY:'Use the task account to verify that the row policy allows access to the intended rows.',
 permission_VERIFY_SLOT_AND_RESUME:'Use a test flow to verify the slot, required WAL and saved position before resuming.',
 permission_VERIFY_BINLOG_AND_RESUME:'Verify that the account can read the retained binlog and test recovery from the saved position.',
 permission_VERIFY_SQLSERVER_CAPTURE_AND_RESUME:'Use a test flow to verify the CDC capture job, log retention and saved LSN.',
 permission_DATABASE_CREATE_GRANTED:'The login role can create a schema in this database.',permission_DATABASE_CREATE_MISSING:'Provision the target schema or grant permission to create it.',
 permission_SCHEMA_USAGE_CREATE_GRANTED:'The login role can access and create objects in this schema.',permission_SCHEMA_USAGE_CREATE_MISSING:'Review the schema USAGE and CREATE grants.',
 permission_RELATION_MISSING_OR_UNSUPPORTED:'The relation could not be verified. Review the mapping, object type and whether the table exists.',
 permission_RELATION_GRANTS_MISSING:'Review schema access and the relevant table read or write grants.',
 permission_RECEIPT_ROW_LOCK_GRANT_MISSING:'Grant the UPDATE privilege needed to lock the receipt or ownership row, and retain the corresponding read privilege.',
 permission_ROW_SECURITY_ENABLED:'The table enables row security. Verify which rows the login role can read or write.',
 permission_ROW_SECURITY_POLICY_PRESENT:'A row-security policy exists. Verify which rows the login role can read or write.',
 permission_OCEANBASE_DDL_NOT_ATTEMPTED:'This check uses read-only plans. Ask the DBA to review schema creation and management privileges.',
 permission_OCEANBASE_DML_PLANS_OBSERVED:'The required read and write-plan privileges were observed for the existing table.',
 permission_OCEANBASE_PLAN_UNCONFIRMED:'The privilege plan could not be verified. Check the tenant, account grants and object status.',
 permission_TARGET_LAYOUT:'Destination receipt layout',
 permission_OCEANBASE_TARGET_LAYOUT_LEGACY:'Legacy receipts were observed. An existing task resumes with its original receipt.',
 permission_OCEANBASE_TARGET_LAYOUT_UNCONFIRMED:'The OceanBase receipt catalog could not be read.',
 permission_OCEANBASE_TARGET_LAYOUT_MIXED:'The destination contains both receipt layouts. Verify the original receipts and ownership table.',
 permission_OCEANBASE_TARGET_LAYOUT_OBJECT_INVALID:'A reserved receipt name is occupied by another type of object.',
 permission_OCEANBASE_TARGET_LAYOUT_OBJECT_SHAPE_INVALID:'The destination receipt definition differs from what the task expects.',
 permission_OCEANBASE_TARGET_LAYOUT_RECEIPT_LOST:'Existing destination receipts are incomplete. Verify the original management database.',
 OCEANBASE_TARGET_LAYOUT_REBUILD_REQUIRED:'This management database holds legacy receipts. Give a new task separate clean management and business destinations.',
 GAUSS_LEGACY_TARGET_LAYOUT_MIXED:'The destination contains two receipt layouts. Keep the task stopped and verify its original receipts.',
 GAUSS_LEGACY_TARGET_LAYOUT_OBJECT_INVALID:'The reserved receipt object has an incompatible type, primary key or storage layout.',
 GAUSS_LEGACY_TARGET_LAYOUT_INCOMPLETE:'An existing task has incomplete receipts or ownership. Check its original database and backup.',
 GAUSS_LEGACY_TARGET_LAYOUT_CHANGED:'The endpoint or receipt objects changed. Verify the original configuration and checkpoint.',
 GAUSS_LEGACY_TARGET_IDENTITY_REQUIRED:'The legacy receipt does not match this task and subscription. Give a new task a separate destination namespace.',
 GAUSS_LEGACY_TARGET_ENGINE_UNSUPPORTED:'This endpoint did not pass engine verification for the legacy GAUSS profile. Review the connection product.',
 GAUSS_LEGACY_TARGET_TOPOLOGY_UNCONFIRMED:'This endpoint did not pass standalone identity verification for the legacy GAUSS profile. Review the actual deployment.',
 DM_TARGET_LAYOUT_REVIEW_REQUIRED:'Renamed Dameng receipt or ownership objects are present. Keep the task stopped and verify the migration stage.',
 DM_TARGET_LAYOUT_CATALOG_UNAVAILABLE:'The Dameng catalog could not be read. Check the connection and the account’s catalog privileges, then retry.',
 permission_RELATION_GRANTS_OBSERVED:'The corresponding schema and relation grants were observed.',permission_CATALOG_UNAVAILABLE:'Catalog grants could not be verified. Check the connection and retry.'
});
function renderProjection(result){
 const preview=result?.projectionPreview;
 const tables=Array.isArray(preview?.tables)?preview.tables:[];
 const permissions=result?.permissionReview||preview?.permissionReview;
 if(!tables.length&&!permissions?.checks?.length)return null;
 const details=text('details','','projection-preview'),plans=text('div');
 details.append(text('summary',t('projectionPreview')),text('p',t(preview?.wizardChecks
  ?'wizardReadOnlyScope':'projectionPlanScope'),'subtle'));
 if(permissions?.checks?.length){
  const review=text('details'),list=text('ul');
  review.append(text('summary',t('projectionPermissions')),text('p',t('permissionScope'),'subtle'));
  for(const check of permissions.checks){
   const label=[t('permission_'+check.action),check.target,check.object,t('permission_'+check.state)].filter(Boolean).join(' · ');
   const row=text('li');row.append(text('strong',label),text('p',t('permission_'+check.evidence),'subtle'));
   const remedyKey=check.remedy&&'permission_'+check.remedy;
   const remedy=remedyKey&&t(remedyKey);
   if(remedy&&remedy!==remedyKey)row.append(text('p',remedy,'subtle'));
   list.append(row);
  }
  review.append(list);if(permissions.truncated)review.append(text('p',t('indexPreviewLimited'),'subtle'));details.append(review);
 }
 if(preview?.messageEnvelope){
  const envelope=preview.messageEnvelope,message=text('details');
  message.append(text('summary',t('projectionMessageFormat')+' · '+envelope.version));
  for(const [field,label] of [['eventFields','projectionEventFields'],['changeFields','projectionChangeFields'],['cellFields','projectionCellFields']]){
   if(Array.isArray(envelope[field]))message.append(text('p',t(label)+' · '+envelope[field].join(', ')));
  }
  details.append(message);
 }
 for(const item of tables){
  const plan=text('details'),source=[item.sourceDatabase,item.sourceSchema,item.sourceTable].filter(Boolean).join('.');
  const destination=item.channel||[item.targetNamespace,item.targetTable].filter(Boolean).join('.');
  plan.append(text('summary',item.target+' · '+source+' → '+destination));
  const viewport=text('div','','structure-table'),table=text('table'),head=text('thead'),header=text('tr'),body=text('tbody');
  viewport.tabIndex=0;
  viewport.setAttribute('role','region');viewport.setAttribute('aria-label',t('projectionPreview')+' · '+item.target);
  for(const title of ['projectionColumn','projectionSourceType','projectionTarget','projectionTargetType']){
   const cell=text('th',t(title));cell.scope='col';header.append(cell);
  }
  head.append(header);
  for(const field of item.columns||[]){
   const row=text('tr');
   const type=field.targetType||t('projectionUnavailable')+(field.reason?' · '+field.reason:'');
   for(const value of [field.source,field.sourceType,field.target,type])row.append(text('td',String(value??'—')));
   body.append(row);
  }
  table.append(head,body);viewport.append(table);plan.append(viewport);
  if(item.columnsTruncated)plan.append(text('p',t('indexPreviewLimited'),'subtle'));
  plans.append(plan);
 }
 details.append(plans);
 if(preview?.truncated)details.append(text('p',t('indexPreviewLimited'),'subtle'));
 return details;
}
function renderMappingPreview(root,result){
 const panel=renderProjection(result);
 if(panel)panel.open=true;
 const native=renderGaussDistributionReview(result);
 root.replaceChildren(text('p',result.nodeId+' · '+new Date(result.observedAt).toLocaleString(),'subtle'));
 if(result.placementScope==='AUTO_SAMPLE')root.append(text('p',t('wizardAutoPreflight'),'callout'));
 const checks=result.projectionPreview?.wizardChecks;
 if(Array.isArray(checks)&&checks.length){
  const list=text('ul','','wizard-checks');
  for(const row of checks){
   const state=row.state==='OBSERVED'?'OBSERVED':row.state==='BLOCKED'?'BLOCKED':'UNCONFIRMED';
   const item=text('li','','wizard-check'),label=text('div','','wizard-check-label');
   item.dataset.preflightState=state;
   const status=text('span',t('wizardCheckState_'+state),'badge '+(state==='OBSERVED'?'good':state==='BLOCKED'?'bad':''));
   label.append(text('strong',[row.id,t('wizardCheck_'+row.scope),row.object].filter(Boolean).join(' · ')),status);
   const key='permission_'+row.code;
   const evidence=t(key);
   item.append(label,text('p',evidence===key?explain(row.code):evidence,'subtle'));
   const remedy=row.remedy&&t('permission_'+row.remedy);
   if(remedy&&remedy!=='permission_'+row.remedy)item.append(text('p',remedy,'subtle'));
   list.append(item);
  }
  root.append(text('h3',t('wizardChecks')),list);
 }
 if(panel)root.append(panel);
 if(native)root.append(native);
 else if(!panel&&!checks?.length)root.append(text('p',t('projectionPreviewEmpty'),'subtle'));
 const indexes=renderIndexPreview(result);
 if(indexes)root.append(indexes);
}
Object.assign(messages.zh,{
 STATEFUL_TARGET_PROVIDER_NOT_INSTALLED:'缺少文档或键值目标连接器。请核对控制端和执行节点的制品。',
 STATEFUL_TARGET_DEPENDENCY_UNAVAILABLE:'文档或键值目标连接器缺少兼容的依赖，请核对执行节点的制品。',
 HISTORICAL_START_PROVIDER_NOT_INSTALLED:'缺少执行历史起点核对所需的源端连接器，请核对执行节点的制品。',
 ANALYTICAL_TARGET_PROVIDER_NOT_INSTALLED:'缺少分析目标连接器。请在控制端和执行节点安装对应 JAR 后重启。',
 ANALYTICAL_TARGET_PROFILE_UNSUPPORTED:'此分析目标档案仅支持 MySQL 源端、本地同步日志和从全量开始的任务。',
 ANALYTICAL_TARGET_DEPENDENCY_UNAVAILABLE:'分析目标连接器缺少兼容的依赖。',
 JDBC_TARGET_PROVIDER_NOT_INSTALLED:'缺少 JDBC 目标连接器。请在控制端和执行节点安装对应 JAR 后重启。',
 JDBC_TARGET_PROFILE_UNSUPPORTED:'当前 JDBC 档案支持本地日志下的全量或全量加增量。',
 JDBC_TARGET_OPTION_INVALID:'请检查目标连接器的专有配置字段。',
 MESSAGE_CONNECTOR_NOT_INSTALLED:'任务需要的消息目标连接器未安装。请将对应 JAR 加入控制端和执行节点的 classpath，然后重启。',
 MESSAGE_CONNECTOR_DEPENDENCY_UNAVAILABLE:'消息目标连接器缺少兼容的依赖。请核对其 SDK 版本与执行节点的 classpath。',
 CONNECTOR_SPI_VERSION_UNSUPPORTED:'连接器与当前核心版本不兼容。请安装兼容的连接器版本。',
 REDIS_SOURCE_KEY_LIMIT:'选中的 Redis 逻辑库超过 10,000 个键。请选择较小的源库。',
 REDIS_SOURCE_SCAN_LIMIT:'Redis 键空间扫描超出安全上限。请选择键空间较小的逻辑库。',
 REDIS_SOURCE_ROW_LIMIT:'存在超过 512 字节的键名或超过 256 KiB 的值。请选用大小符合要求的源库。',
 REDIS_SOURCE_BYTES_LIMIT:'字符串键和值合计超过 4 MiB。请选用较小的源库。',
 REDIS_SOURCE_PERMISSION_DENIED:'请核对 Redis 用户、凭据与逻辑库选择权限。全量读取需要 INFO、EVAL_RO、DBSIZE、SCAN、STRLEN、GET、PEXPIRETIME 和选中逻辑库字符串键的读权限。',
 REDIS_SOURCE_STANDALONE_74_REQUIRED:'请选择 Redis 7.4 单实例主节点的连接地址。',
 REDIS_SOURCE_READ_REJECTED:'Redis 拒绝只读快照。请检查源端是否允许运行 EVAL_RO 和字符串读取。',
 wizardMessageReview:'可直接填写资源名称。消费组、订阅或队列应供此任务专用。进入检查计划后，可预检已选资源并查看消息落库或转发格式。',
 wizardCheckState_OBSERVED:'已验证',wizardCheckState_BLOCKED:'阻断',wizardCheckState_UNCONFIRMED:'待验证',
 wizardCheck_SOURCE_PRIVILEGES:'源权限',wizardCheck_MAPPING:'同步映射',wizardAutoPreflight:'自动分配将在保存时决定执行节点。本次只验证上方所示节点。',
 wizardReadOnlyScope:'预检按节点和账号读取元数据或执行只读检查，未验证的项目会单独标出。',
 WIZARD_PERMISSION_CHECK_PENDING:'无法完整确认该范围的权限，请查看所选对象及账号。',
 WIZARD_TARGET_CHECK_UNAVAILABLE:'当前连接器未提供这项检查，请核对目标对象和权限。',
 WIZARD_PREREQUISITE_PENDING:'请先解决源端或映射的阻断项。',SOURCE_FAILED:'无法读取源对象，请检查连接和同步范围。',
 wizardChecks:'任务预检',wizardCheck_SOURCE_RESOURCE:'源对象',wizardCheck_DESTINATION_RESOURCE:'目标消息资源',
 wizardCheck_DESTINATION_STRUCTURE:'目标已有结构',wizardCheck_DESTINATION_PRIVILEGES:'目标权限',
 WIZARD_RESOURCE_OBSERVED:'已核查所配置的源资源。',WIZARD_CHECK_OBSERVED:'已完成读取检查。',
 WIZARD_DESTINATION_CHECK_FAILED:'无法核查目标。请检查连接、资源和权限。'
});
Object.assign(messages.en,{
 STATEFUL_TARGET_PROVIDER_NOT_INSTALLED:'Check that the controller and executor include the required document or key-value target provider.',
 STATEFUL_TARGET_DEPENDENCY_UNAVAILABLE:'Check the executor artifact for the document or key-value target provider’s required dependency.',
 HISTORICAL_START_PROVIDER_NOT_INSTALLED:'Check that the executor includes the source provider required to verify a historical start.',
 ANALYTICAL_TARGET_PROVIDER_NOT_INSTALLED:'Install the required analytical destination provider on the controller and executor, then restart.',
 ANALYTICAL_TARGET_PROFILE_UNSUPPORTED:'This analytical profile requires a MySQL source, a local journal and a task starting with a snapshot.',
 ANALYTICAL_TARGET_DEPENDENCY_UNAVAILABLE:'The installed analytical connector needs a compatible dependency.',
 JDBC_TARGET_PROVIDER_NOT_INSTALLED:'Install the required JDBC destination provider on the controller and executor, then restart.',
 JDBC_TARGET_PROFILE_UNSUPPORTED:'This JDBC profile supports a snapshot with optional incremental changes and a local journal.',
 JDBC_TARGET_OPTION_INVALID:'Check the product-specific destination options.',
 MESSAGE_CONNECTOR_NOT_INSTALLED:'This task requires a message connector that is missing. Add its JAR to the controller and executor classpaths, then restart.',
 MESSAGE_CONNECTOR_DEPENDENCY_UNAVAILABLE:'The message connector needs a compatible dependency. Verify its SDK version and the executor classpath.',
 CONNECTOR_SPI_VERSION_UNSUPPORTED:'The connector requires a different core SPI version. Install a compatible connector version.',
 REDIS_SOURCE_KEY_LIMIT:'The Redis logical database contains more than 10,000 keys. Choose a smaller source database.',
 REDIS_SOURCE_SCAN_LIMIT:'The Redis key scan exceeded its iteration limit. Choose a logical database with a smaller keyspace.',
 REDIS_SOURCE_ROW_LIMIT:'A Redis key exceeds 512 bytes or a value exceeds 256 KiB. Choose a source database within these limits.',
 REDIS_SOURCE_BYTES_LIMIT:'String keys and values exceed 4 MiB in total. Choose a smaller source database.',
 REDIS_SOURCE_PERMISSION_DENIED:'Check the Redis user, credentials and logical database access. The snapshot requires INFO, EVAL_RO, DBSIZE, SCAN, STRLEN, GET, PEXPIRETIME and read access to string keys in the selected logical database.',
 REDIS_SOURCE_STANDALONE_74_REQUIRED:'Choose a Redis 7.4 standalone primary endpoint.',
 REDIS_SOURCE_READ_REJECTED:'Redis rejected the read-only snapshot. Verify access to EVAL_RO and string reads.',
 wizardMessageReview:'You can enter resource names directly. Use a group, subscription, or queue dedicated to this task. The review step can check the selected resources and show the destination record or forwarding format.',
 wizardCheckState_OBSERVED:'Verified',wizardCheckState_BLOCKED:'Blocked',wizardCheckState_UNCONFIRMED:'Pending verification',
 wizardCheck_SOURCE_PRIVILEGES:'Source privileges',wizardCheck_MAPPING:'Synchronization mappings',
 wizardAutoPreflight:'Automatic placement chooses an executor when the task is saved. This preview covers the node shown above.',
 wizardReadOnlyScope:'Preflight inspects metadata and runs read-only checks with the selected accounts. Pending checks are shown individually.',
 WIZARD_PERMISSION_CHECK_PENDING:'This scope could not be fully checked. Review the account and selected objects.',
 WIZARD_TARGET_CHECK_UNAVAILABLE:'This connector does not provide this check. Review destination objects and permissions.',
 WIZARD_PREREQUISITE_PENDING:'Resolve the source or mapping blocker first.',SOURCE_FAILED:'The source objects could not be read. Review the connection and synchronization scope.',
 wizardChecks:'Task preflight',wizardCheck_SOURCE_RESOURCE:'Source resource',wizardCheck_DESTINATION_RESOURCE:'Destination resource',
 wizardCheck_DESTINATION_STRUCTURE:'Existing destination structure',wizardCheck_DESTINATION_PRIVILEGES:'Destination privileges',
 WIZARD_RESOURCE_OBSERVED:'The configured source resource was checked.',WIZARD_CHECK_OBSERVED:'Read-only check completed.',
 WIZARD_DESTINATION_CHECK_FAILED:'The destination could not be checked. Verify the connection, resource and permissions.'
});
function gaussNativeLabel(value){
 const key='gaussNative_'+value,label=t(key);
 return label===key?t('gaussNativeUnconfirmed'):label;
}
function renderGaussDistributionReview(result){
 const entries=result?.gaussDistributionReview??result?.projectionPreview?.gaussDistributionReview;
 if(!Array.isArray(entries)||!entries.length)return null;
 const limit=8,review=text('details','','projection-preview gauss-distribution-review');
 review.open=true;
 review.append(text('summary',t('gaussNativeTitle')));
 for(const entry of entries.slice(0,limit)){
  if(!entry||typeof entry.targetId!=='string')continue;
  const target=text('section','','gauss-distribution-target');
  target.append(text('h4',entry.targetId+' · '+gaussNativeLabel(entry.state)),
   text('p',t('gaussNativeWrite')+' · '+gaussNativeLabel(entry.writeGate),'subtle'),
   text('p',t('gaussNativeRecovery')+' · '+gaussNativeLabel(entry.recovery),'subtle'));
  if(entry.state==='CATALOG_OBSERVED'&&entry.review){
   if(entry.review?.managementSchema)target.append(text('p',t('gaussNativeManagementSchema')+' · '+entry.review.managementSchema,'subtle'));
   for(const [field,label] of [['managementDdl','gaussNativeManagementDdl'],['receiptDml','gaussNativeReceiptDml']]){
    if(entry.review?.[field])target.append(text('p',t(label)+' · '+gaussNativeLabel(entry.review[field]),'subtle'));
   }
   const tables=Array.isArray(entry.review?.tables)?entry.review.tables:[];
   if(!tables.length)target.append(text('p',t('gaussNativeEmpty'),'subtle'));
   for(const table of tables.slice(0,limit)){
    if(!table||typeof table.table!=='string')continue;
    const detail=text('details','','gauss-distribution-table');
    const columns=Array.isArray(table.distributionColumns)?table.distributionColumns:[];
    const existing=Array.isArray(table.existing)?table.existing:[];
    detail.append(text('summary',[table.schema,table.table].filter(Boolean).join('.')+' · '+gaussNativeLabel(table.catalogState)));
    for(const [label,value] of [
     ['gaussNativeDistribution',columns.length?columns.slice(0,limit).join(', '):t('gaussNativeUnconfirmed')],
     ['gaussNativeCoverage',gaussNativeLabel(table.identityCoverage)],
     ['gaussNativeUpdate',gaussNativeLabel(table.updateAssessment)],
     ['gaussNativeIndexes',existing.length.toLocaleString()]
    ])detail.append(text('p',t(label)+' · '+value,'subtle'));
    for(const [field,label] of [['schemaDdl','gaussNativeSchemaDdl'],['tableDml','gaussNativeTableDml']]){
     if(table[field])detail.append(text('p',t(label)+' · '+gaussNativeLabel(table[field]),'subtle'));
    }
    if(existing.length){
     const list=text('ul');
     for(const index of existing.slice(0,limit)){
      if(!index||typeof index.name!=='string')continue;
      const flags=[[index.unique,'gaussNativeIndexUnique','gaussNativeIndexNonUnique'],
       [index.valid,'gaussNativeIndexValid','gaussNativeIndexInvalid'],
       [index.ready,'gaussNativeIndexReady','gaussNativeIndexNotReady']];
      list.append(text('li',[index.name,gaussNativeLabel(index.kind),...flags
       .filter(([value])=>typeof value==='boolean').map(([value,yes,no])=>t(value?yes:no))].join(' · ')));
     }
     detail.append(list);
    }
    if(columns.length>limit||existing.length>limit||table.indexesTruncated)detail.append(text('p',t('indexPreviewLimited'),'subtle'));
    target.append(detail);
   }
   if(tables.length>limit||entry.review.truncated)
    target.append(text('p',t('indexPreviewLimited'),'subtle'));
  }
  review.append(target);
 }
 if(entries.length>limit)review.append(text('p',t('indexPreviewLimited'),'subtle'));
 return review.children.length>1?review:null;
}
function renderIndexPreview(result){
 const gauss=result?.gaussIndexReview||result?.projectionPreview?.gaussIndexReview;
 const plans=Array.isArray(result?.indexPlans)?result.indexPlans:[];
 const gaussPlans=Array.isArray(gauss?.entries)?gauss.entries:[];
 const sourceUnavailable=gauss?.state==='SOURCE_INDEX_METADATA_UNAVAILABLE';
 if(!plans.length&&!gaussPlans.length&&!sourceUnavailable)return null;
 const details=text('details'),list=text('ul');
 details.append(text('summary',t('indexPreview')));
 for(const plan of [...plans,...gaussPlans]){
  const action=plan.action==='CREATE'&&(plan.unique||plan.targetUnique)?'CREATE_UNIQUE':plan.action;
  const table=plan.table||[plan.sourceDatabase,plan.sourceSchema,plan.sourceTable].filter(Boolean).join('.');
  const routed=plan.targetSchema&&plan.targetTable?table+' → '+plan.targetSchema+'.'+plan.targetTable:table;
  list.append(text('li',[plan.target||plan.targetId,routed,plan.sourceIndex,t('indexPlan_'+action)].join(' · ')));
 }
 if(list.children.length)details.append(list);
 if(gaussPlans.some(plan=>plan.targetProduct==='GAUSSDB'))details.append(text('p',t('indexPreviewGaussDistributed'),'subtle'));
 if(sourceUnavailable)details.append(text('p',t('indexPreviewSourceUnavailable'),'subtle'));
 if(result.indexPlansTruncated||gauss?.omittedEntries>0)details.append(text('p',t('indexPreviewLimited'),'subtle'));
 return details;
}
function renderTaskStatus(body,task){
 const status=task.status,global=globalTasks(),grid=text('div','','status-grid');
 const finished=task.workerState==='SNAPSHOT_DONE';
 const rows=[
  ...(finished?[]:[['desiredTaskState',task.desired],['sharedState',status.run_state]]),['phase',status.phase],
  [global||task.ratisRemote?'globalWorker':'worker',task.workerState],
  ['captureSequence',status.captured_sequence??status.lastSequence],
  ['pendingTransactions',status.pending_transactions],
  ['executionObservation',task.statusAvailable?'currentObservation':task.observedAt?'staleTaskObservation':'noTaskObservation'],
  ['observed',task.observedAt?new Date(task.observedAt).toLocaleString():'—']
 ];
 if(global&&task.ownerControlState)rows.push(['ownerControlLease',task.ownerControlState]);
 if(!task.ownerNodeId&&session?.nodeId)rows.push(['ownerNode',session.nodeId]);
 if(task.formatVersion===1||global&&task.captureLeaseState)rows.push(['captureLease','lease_'+(task.captureLeaseState||'UNKNOWN')]);
 if(status.capture_lsn)rows.push(['captureLsn',status.capture_lsn]);
 if(status.capture_scn)rows.push(['captureScn',status.capture_scn]);
 for(const [key,value] of rows){
  const item=text('div');item.dataset.taskStatus=key;
  item.append(text('span',t(key)),text('strong',value==null?'—':t(String(value))));
  grid.append(item);
 }
 body.append(grid);
}
Object.assign(messages.zh,{
 ARCHIVED:'已归档',archive_task:'归档任务',restore_archived_task:'恢复归档任务',archivedAt:'归档时间',archivedBy:'归档人',
 TASK_ARCHIVED:'任务已归档，原配置和断点已保留。',TASK_ARCHIVE_RESTORED:'已恢复为停止状态，可从原断点启动。',
 TASK_ARCHIVE_STOP_REQUIRED:'停止任务并等待执行进程退出后，再归档。',TASK_NOT_ARCHIVED:'任务当前处于活动列表。',
 delete_archived_task:'删除归档任务',taskDeleteConfirmation:'输入任务 ID 确认',taskDeleteHelp:'任务将从列表移除。目标数据、日志和审计记录将保留，任务 ID 不可再次使用。',
 TASK_DELETE_CONFIRMATION_REQUIRED:'请输入一致的任务 ID。',TASK_DELETED:'归档任务已删除。'
});
Object.assign(messages.en,{
 ARCHIVED:'Archived',archive_task:'Archive task',restore_archived_task:'Restore archived task',archivedAt:'Archived at',archivedBy:'Archived by',
 TASK_ARCHIVED:'The task is archived. Its configuration and checkpoints are retained.',
 TASK_ARCHIVE_RESTORED:'The task is stopped and can start from its existing checkpoint.',
 TASK_ARCHIVE_STOP_REQUIRED:'Stop the task and wait for its Worker to exit before archiving.',
 TASK_NOT_ARCHIVED:'The task is currently in the active task list.',
 delete_archived_task:'Delete archived task',taskDeleteConfirmation:'Enter the task ID to confirm',taskDeleteHelp:'The task leaves the list. Target data, journals and audit records are retained, and the task ID is reserved.',
 TASK_DELETE_CONFIRMATION_REQUIRED:'Enter the matching task ID.',TASK_DELETED:'The archived task was deleted.'
});
function renderTaskArchival(actions,task,pending){
 if(globalTasks()||!can('TASK_CONFIG')||!task.revision||!['STOPPED','ARCHIVED'].includes(task.desired))return;
 const action=task.desired==='ARCHIVED'?'RESTORE_ARCHIVED_TASK':'ARCHIVE_TASK';
 const button=text('button',t(action.toLowerCase()),'quiet');
 button.dataset.taskArchival=action;
 button.disabled=pending||task.workerState!=='STOPPED';
 button.onclick=()=>command(task,action);
 actions.append(button);
 if(action==='RESTORE_ARCHIVED_TASK'){
  const remove=text('button',t('delete_archived_task'),'quiet');
  remove.dataset.taskArchival='DELETE_ARCHIVED_TASK';remove.disabled=button.disabled;
  remove.onclick=()=>openTaskDelete(task);
  actions.append(remove);
 }
}
function openTaskDelete(task){
 taskDeleteDialog?.close();
 const operationId=requestId();
 const dialog=text('dialog'),form=text('form'),title=text('h2',t('delete_archived_task')),close=text('button',t('close'),'quiet');
 const label=text('label'),input=text('input'),id=text('code',task.id),message=text('p','','error');
 const footer=text('div'),submit=text('button',t('delete_archived_task'));
 submit.type='submit';submit.disabled=true;
 input.autocomplete='off';input.spellcheck=false;input.required=true;
 input.oninput=()=>{submit.disabled=input.value!==task.id;};
 label.append(text('span',t('taskDeleteConfirmation')),input);
 footer.append(submit);
 title.id='delete-task-heading';dialog.setAttribute('aria-labelledby',title.id);
 close.onclick=()=>dialog.close();
 dialog.addEventListener('close',()=>{dialog.remove();if(taskDeleteDialog===dialog)taskDeleteDialog=null;},{once:true});
 layoutDialog(dialog,title,close,[text('p',t('taskDeleteHelp')),id,label,message],footer,form);
 form.onsubmit=async event=>{
  event.preventDefault();
  if(submit.disabled||input.value!==task.id)return;
  submit.disabled=true;input.disabled=true;message.textContent='';
  try{
   const result=await api('/tasks/'+encodeURIComponent(task.id)+'/actions',{method:'POST',
    headers:{'Content-Type':'application/json','X-Request-ID':operationId},
    body:JSON.stringify({action:'DELETE_ARCHIVED_TASK',expectedRevision:task.revision,confirmedTaskId:input.value,
     ...(task.ownerNodeId?{expectedOwnerNodeId:task.ownerNodeId}:{})})});
   dialog.close();notify(t(result.desired==='DELETED'?'TASK_DELETED':'accepted'));await refresh();
  }catch(error){if(dialog.open){message.textContent=error.message;input.disabled=false;submit.disabled=false;}}
 };
 document.body.append(dialog);taskDeleteDialog=dialog;showManagedDialog(dialog);input.focus();
}
Object.assign(messages.zh,{
 structureBrowser:'查看数据库结构',structureEntry:'连接',structureSource:'源库',structureNamespace:'配置的库或 Schema',
 structureInstalled:'数据库实际结构',structureRefresh:'刷新结构',structureNext:'下一页',structurePrevious:'上一页',structurePage:'第 {page} 页',
 structureFindConnection:'搜索源或目标连接',structureNoConnectionMatch:'没有匹配的连接。',
 structureTableList:'同步范围内的表',structureFilter:'筛选本页表',structureNoMatch:'本页没有匹配的表。',
 structureSelectTable:'选择一张表查看字段、索引和约束。',structureColumns:'字段',structurePrimary:'主键',structureForeign:'外键',structureConstraints:'其他约束',structureIndexes:'索引',structureObserved:'读取时间',
 structureName:'名称',structureType:'类型',structureNullable:'允许空值',structureGenerated:'生成列',structurePosition:'顺序',
 structureSize:'长度或精度',structureScale:'小数位',structureColumn:'列名',structureReferencedCatalog:'引用库',structureReferencedSchema:'引用 Schema',
 structureReferencedTable:'引用表',structureReferencedColumn:'引用列',structureUnique:'唯一',structureDirection:'方向',
 structureUnavailable:'当前目标协议未提供数据库结构。',structureEmpty:'当前范围没有可见对象。',
 structureYes:'是',structureNo:'否',structureAscending:'升序',structureDescending:'降序',
 structureTable:'表',structureView:'视图',structureMaterializedView:'物化视图',
 structurePartial:'驱动未提供部分结构信息。',structureReading:'正在读取结构…',
 STRUCTURE_READ_BUSY:'执行节点正在读取其他结构。请稍后刷新。',
 STRUCTURE_NAMESPACE_NOT_CONFIGURED:'此库或 Schema 不在任务配置范围内。',
 STRUCTURE_NAMESPACE_NOT_VISIBLE:'已连接的数据库与任务中配置的数据库不同。',
 STRUCTURE_TABLE_NOT_CONFIGURED:'此表不在任务配置范围内。',STRUCTURE_TARGET_UNKNOWN:'此任务没有配置该目标。',
 STRUCTURE_PROFILE_UNSUPPORTED:'此连接档案暂不提供结构浏览。',STRUCTURE_TABLE_NOT_VISIBLE:'表不可见，可能已删除或读取权限已变更。',
 STRUCTURE_DETAIL_LIMIT:'此表的结构超过浏览器当前可显示的条目数。'
});
Object.assign(messages.en,{
 structureBrowser:'Browse database structure',structureEntry:'Connection',structureSource:'Source database',structureNamespace:'Configured database or schema',
 structureInstalled:'Live database structure',structureRefresh:'Refresh structure',structureNext:'Next page',
 structurePrevious:'Previous page',structurePage:'Page {page}',
 structureFindConnection:'Find a source or destination',structureNoConnectionMatch:'No connections match.',
 structureTableList:'Tables in scope',structureFilter:'Filter tables on this page',structureNoMatch:'No tables match on this page.',
 structureSelectTable:'Choose a table to see its columns, indexes and constraints.',structureColumns:'Columns',structurePrimary:'Primary key',structureForeign:'Foreign keys',structureConstraints:'Other constraints',structureIndexes:'Indexes',structureObserved:'Read at',
 structureName:'Name',structureType:'Type',structureNullable:'Nullable',structureGenerated:'Generated',structurePosition:'Position',
 structureSize:'Size or precision',structureScale:'Scale',structureColumn:'Column',structureReferencedCatalog:'Referenced database',structureReferencedSchema:'Referenced schema',
 structureReferencedTable:'Referenced table',structureReferencedColumn:'Referenced column',structureUnique:'Unique',structureDirection:'Direction',
 structureUnavailable:'This destination protocol does not expose database structure.',structureEmpty:'No visible objects in this scope.',
 structureYes:'Yes',structureNo:'No',structureAscending:'Ascending',structureDescending:'Descending',
 structureTable:'Table',structureView:'View',structureMaterializedView:'Materialized view',
 structurePartial:'The driver omitted some structure metadata.',structureReading:'Reading structure…',
 STRUCTURE_READ_BUSY:'The execution node is reading other structures. Refresh shortly.',
 STRUCTURE_NAMESPACE_NOT_CONFIGURED:'This database or schema is outside the configured task scope.',
 STRUCTURE_NAMESPACE_NOT_VISIBLE:'The connection is using a different database from the one configured for this task.',
 STRUCTURE_TABLE_NOT_CONFIGURED:'This table is outside the configured task scope.',
 STRUCTURE_TARGET_UNKNOWN:'This task has no destination with that ID.',
 STRUCTURE_PROFILE_UNSUPPORTED:'Structure browsing is unavailable for this connection profile.',
 STRUCTURE_TABLE_NOT_VISIBLE:'The table is not visible. It may have been removed or its read permissions may have changed.',
 STRUCTURE_DETAIL_LIMIT:'The table has more metadata entries than this browser can display.'
});
function renderStructureTable(section,title,rows,fields){
 if(!rows.length){section.append(text('p',t('structureEmpty'),'subtle'));return;}
 const table=text('table'),head=text('thead'),heading=text('tr'),body=text('tbody');
 for(const field of fields){
  const header=text('th',t('structure'+field[0].toUpperCase()+field.slice(1)));
  header.scope='col';heading.append(header);
 }
 for(const row of rows){
  const item=text('tr');
  for(const field of fields){
   let value=row[field];
   if(['nullable','generated','unique'].includes(field)){
    if(value===true||value==='YES')value=t('structureYes');
    else if(value===false||value==='NO')value=t('structureNo');
   }else if(field==='direction'){
    if(value==='A'||value==='ASC')value=t('structureAscending');
    else if(value==='D'||value==='DESC')value=t('structureDescending');
   }
   item.append(text('td',value==null||value===''?'—':String(value)));
  }
  body.append(item);
 }
 head.append(heading);table.append(head,body);
 table.setAttribute('aria-label',t(title));
 const wrapper=text('div','','structure-table');
 wrapper.tabIndex=0;wrapper.setAttribute('role','region');wrapper.setAttribute('aria-label',t(title));
 wrapper.append(table);section.append(wrapper);
}
function openDatabaseStructure(task){
 structureDialog?.close();
 const dialog=text('dialog','','structure-browser'),title=text('h2',t('structureBrowser'));
 const close=text('button',t('close'),'quiet'),entry=text('select'),namespace=text('select');
 const entryLabel=text('label'),namespaceLabel=text('label'),controls=text('div','','structure-controls');
 const section=text('section','','structure-selected'),observed=text('p','','subtle catalog-observation');
 const message=text('p','','subtle structure-message'),actions=text('div','','structure-footer'),paging=text('div','','structure-paging');
 const layout=text('div','','structure-layout'),objects=text('section','','structure-object-pane');
 const refresh=text('button',t('structureRefresh'),'quiet'),next=text('button',t('structureNext'),'quiet');
 const previous=text('button',t('structurePrevious'),'quiet'),pageStatus=text('span','','subtle structure-page');
 const list=text('div','','structure-objects'),filter=text('input'),filterLabel=text('label','','catalog-filter');
 const noMatch=text('p',t('structureNoMatch'),'subtle');noMatch.hidden=true;
 const listHeading=text('h3',t('structureTableList'),'catalog-section-title');
 listHeading.prepend(catalogObjectIcon('TABLE'));
 filter.type='search';filter.autocomplete='off';filterLabel.append(text('span',t('structureFilter')),filter);
 objects.append(listHeading,filterLabel,list,noMatch);layout.append(objects,section);
 section.append(text('p',t('structureSelectTable'),'subtle structure-empty'));
 filter.oninput=()=>{
  const query=filter.value.trim().toLowerCase();
  for(const button of list.children)button.hidden=!button.textContent.toLowerCase().includes(query);
  noMatch.hidden=!list.children.length||[...list.children].some(button=>!button.hidden);
 };
 let choices=[],sequence=0,cursor=null,table=null,offsets=[null],activePage=0,activeGroup='columns';
 title.id='database-structure-heading';dialog.setAttribute('aria-labelledby',title.id);
 observed.setAttribute('aria-live','polite');message.setAttribute('role','status');
 entryLabel.append(text('span',t('structureEntry')),entry);namespaceLabel.append(text('span',t('structureNamespace')),namespace);
 controls.append(entryLabel,namespaceLabel);
 pageStatus.setAttribute('role','status');
 paging.hidden=true;
 paging.append(pageStatus,previous,next);actions.append(refresh,paging);
 layoutDialog(dialog,title,close,[controls,observed,message,layout],actions);
 close.onclick=()=>dialog.close();
 dialog.addEventListener('close',()=>{dialog.remove();if(structureDialog===dialog)structureDialog=null;},{once:true});
 refresh.disabled=previous.disabled=next.disabled=true;
 const option=(name,value)=>{const item=text('option',name);item.value=value;return item;};
 function showDetails(found){
  const heading=text('h3',found.name,'catalog-section-title structure-name');
  heading.prepend(catalogObjectIcon(catalogObjectKind('TABLE',found.type)));
  const typeLabel={'TABLE':'structureTable','BASE TABLE':'structureTable','VIEW':'structureView',
    'MATERIALIZED VIEW':'structureMaterializedView'}[String(found.type).toUpperCase()];
  const identity=text('div','','structure-identity');
  identity.append(heading,text('span',typeLabel?t(typeLabel):found.type||'','structure-type'));
  section.replaceChildren(identity);
  const groups=[
   ['columns','structureColumns',['name','type','nullable','size','scale','generated','position'],'COLUMN'],
   ['primaryKeys','structurePrimary',['name','column','position'],'KEY'],
   ['foreignKeys','structureForeign',['name','column','position','referencedCatalog','referencedSchema','referencedTable','referencedColumn'],'KEY'],
   ['constraints','structureConstraints',['name','type'],'KEY'],
   ['indexes','structureIndexes',['name','column','type','position','unique','direction'],'INDEX']
  ].filter(([group])=>group==='columns'||found[group]?.length);
  const navigation=text('div','','structure-properties'),fields=text('div','','structure-fields');
  navigation.setAttribute('role','group');navigation.setAttribute('aria-label',t('structureInstalled'));
  function display(group){
   const [key,label,keys]=group;
   activeGroup=key;
   for(const item of navigation.children)item.setAttribute('aria-pressed',String(item.dataset.structureGroup===key));
   fields.replaceChildren();
   renderStructureTable(fields,label,found[key]||[],keys);
  }
  for(const group of groups){
   const [key,label,,icon]=group,button=text('button','','quiet');
   button.type='button';button.dataset.structureGroup=key;
   button.append(catalogObjectIcon(icon),text('span',t(label)));
   button.onclick=()=>display(group);
   navigation.append(button);
  }
  section.append(navigation,fields);
  display(groups.find(([key])=>key===activeGroup)||groups[0]);
  if(found.unavailable?.length)section.append(text('p',t('structurePartial'),'subtle structure-limit-note'));
 }
 async function load(selection,draw){
  const ticket=++sequence;refresh.disabled=previous.disabled=next.disabled=true;
  message.textContent=t('structureReading');
  try{
   const result=await api('/tasks/'+encodeURIComponent(task.id)+'/structure',{method:'POST',
    headers:{'Content-Type':'application/json'},body:JSON.stringify({expectedRevision:task.revision,selection})});
   if(!dialog.open||ticket!==sequence)return;
   if(result.revision!==task.revision)throw new Error(explain('REVISION_CHANGED'));
   message.textContent='';
   if(result.observedAt)observed.textContent=[result.catalog,result.schema,result.ownerNodeId,
    t('structureObserved')+' · '+new Date(result.observedAt).toLocaleString()].filter(Boolean).join(' · ');
   draw(result);
  }catch(error){if(dialog.open&&ticket===sequence)message.textContent=error.message;}
  finally{if(dialog.open&&ticket===sequence){
   refresh.disabled=!choices[Number(entry.value)]?.available||!namespace.value;
   previous.disabled=activePage===0||refresh.disabled;
   next.disabled=!cursor||refresh.disabled;
  }}
 }
 function selection(){return {target:choices[Number(entry.value)]?.id,namespace:namespace.value};}
 function readTable(button,name){
  table=name;activeGroup='columns';
  section.replaceChildren();
  list.querySelector('[aria-current]')?.removeAttribute('aria-current');
  button.setAttribute('aria-current','true');
  load({...selection(),table:name},detail=>showDetails(detail.table));
 }
 function page(index,offset,focus=false){
  ++sequence;table=null;
  section.replaceChildren(text('p',t('structureSelectTable'),'subtle structure-empty'));list.replaceChildren();
  noMatch.hidden=true;filter.value='';
  layout.hidden=false;
  const available=choices[Number(entry.value)]?.available;
  if(!available||!namespace.value){
   message.textContent=t(available?'structureEmpty':'structureUnavailable');
   layout.hidden=true;pageStatus.textContent='';paging.hidden=true;
   previous.disabled=next.disabled=refresh.disabled=true;
   return;
  }
  load({...selection(),after:offset},result=>{
   activePage=index;offsets[index]=offset;cursor=result.next||null;
   pageStatus.textContent=t('structurePage').replace('{page}',String(index+1));
   paging.hidden=index===0&&!cursor;
   for(const name of result.tables){
    const button=text('button','','catalog-object-name');button.type='button';
    button.append(catalogObjectIcon('TABLE'),text('span',name));
    button.onclick=()=>readTable(button,name);
    list.append(button);
   }
   if(!result.tables.length)section.replaceChildren(text('p',t('structureEmpty'),'subtle structure-empty'));
   if(focus)filter.focus({preventScroll:true});
   if(index===0&&!cursor&&result.tables.length===1)readTable(list.firstElementChild,result.tables[0]);
  });
 }
 function resetPage(){
  cursor=null;activePage=0;offsets=[null];pageStatus.textContent='';paging.hidden=true;
  page(0,null);
 }
 function setNamespaces(){
  observed.textContent='';
  const scopes=choices[Number(entry.value)]?.namespaces||[];
  namespace.replaceChildren(...scopes.map(name=>option(name,name)));
  namespace.disabled=!scopes.length;
  resetPage();
 }
 const decorateEntry=()=>window.RivomeshConnections?.decorateProduct(entry,{
  compact:true,searchLabel:'structureFindConnection',emptyLabel:'structureNoConnectionMatch'
 });
 entry.onchange=()=>{decorateEntry();setNamespaces();};
 namespace.onchange=()=>{observed.textContent='';resetPage();};
 refresh.onclick=()=>table===null?page(activePage,offsets[activePage]):load({...selection(),table},result=>showDetails(result.table));
 next.onclick=()=>{if(cursor)page(activePage+1,cursor,true);};
 previous.onclick=()=>{if(activePage>0)page(activePage-1,offsets[activePage-1],true);};
 document.body.append(dialog);structureDialog=dialog;showManagedDialog(dialog);
 load({},result=>{
  choices=[result.configuration.source,...result.configuration.targets];
  entry.replaceChildren(...choices.map((choice,index)=>{
   const name=choice.id||t('structureSource');
   const product=window.RivomeshConnections?.productLabel(choice.product)||choice.product;
   const item=option(name+' · '+product,String(index));
   item.dataset.product=choice.product;
   item.dataset.pickerName=name;item.dataset.pickerContext=product;
   return item;
  }));
  decorateEntry();
  setNamespaces();
 });
}

Object.assign(messages.zh,{migrate_mysql_journal:'迁移 MySQL 日志对象',migrate_gauss_journal:'迁移 Gauss 系列日志对象',migrate_local_journal:'迁移本地 H2 日志',
 localJournalMigrationApply:'迁移并保留原文件',localJournalMigrationOffline:'停止使用此日志的 Worker。迁移会保留原文件和确认位点，任务保持停止。',
 LOCAL_JOURNAL_MIGRATION_APPLIED:'本地日志已迁移，原文件和确认位点已保留。',
 LOCAL_JOURNAL_MIGRATION_STOP_WORKER_REQUIRED:'等待使用此日志的进程释放文件后再试。',
 journalMigrationOffline:'先备份日志并停止连接此 Schema 的 Worker。迁移保留原确认位点，任务保持停止。',
 journalMigrationApply:'日志已备份，执行迁移',migrate_postgres_journal:'迁移 PostgreSQL 日志对象',
 MYSQL_JOURNAL_MIGRATION_APPLIED:'日志对象已迁移，原确认位点保留。',
 POSTGRES_JOURNAL_MIGRATION_APPLIED:'日志对象已迁移，原确认位点保留。',
 JOURNAL_OBJECT_MIGRATION_STOP_WORKER_REQUIRED:'先停止任务，并等待其 Worker 退出。',
 MYSQL_JOURNAL_MIGRATION_STOP_WORKER_REQUIRED:'停止使用此日志的 Worker，并等待租约释放。',
 POSTGRES_JOURNAL_MIGRATION_STOP_WORKER_REQUIRED:'停止使用此日志的 Worker，并等待租约释放。',
 MYSQL_JOURNAL_MIGRATION_SHARED_NAMESPACE:'此日志 Schema 被多个任务使用，请在维护窗口迁移共享日志。',
 POSTGRES_JOURNAL_MIGRATION_SHARED_NAMESPACE:'此日志 Schema 被多个任务使用，请在维护窗口迁移共享日志。'});
Object.assign(messages.en,{migrate_mysql_journal:'Migrate MySQL journal objects',migrate_gauss_journal:'Migrate Gauss-family journal objects',migrate_local_journal:'Migrate the local H2 journal',
 localJournalMigrationApply:'Migrate and keep the original file',localJournalMigrationOffline:'Stop Workers using this journal. Migration preserves the original file and checkpoints and leaves the task stopped.',
 LOCAL_JOURNAL_MIGRATION_APPLIED:'The local journal has been migrated. The original file and checkpoints are retained.',
 LOCAL_JOURNAL_MIGRATION_STOP_WORKER_REQUIRED:'Wait for all processes using this journal to release the file and retry.',
 journalMigrationOffline:'Back up the journal and stop Workers using this schema. Migration preserves the checkpoints and leaves the task stopped.',
 journalMigrationApply:'Journal backed up, apply migration',migrate_postgres_journal:'Migrate PostgreSQL journal objects',
 MYSQL_JOURNAL_MIGRATION_APPLIED:'Journal objects migrated and original checkpoints preserved.',
 POSTGRES_JOURNAL_MIGRATION_APPLIED:'Journal objects migrated and original checkpoints preserved.',
 JOURNAL_OBJECT_MIGRATION_STOP_WORKER_REQUIRED:'Stop the task and wait for its Worker to exit.',
 MYSQL_JOURNAL_MIGRATION_STOP_WORKER_REQUIRED:'Stop Workers using this journal and wait for their leases to release.',
 POSTGRES_JOURNAL_MIGRATION_STOP_WORKER_REQUIRED:'Stop Workers using this journal and wait for their leases to release.',
 MYSQL_JOURNAL_MIGRATION_SHARED_NAMESPACE:'Several tasks use this journal schema. Migrate the shared journal during a maintenance window.',
 POSTGRES_JOURNAL_MIGRATION_SHARED_NAMESPACE:'Several tasks use this journal schema. Migrate the shared journal during a maintenance window.'});
function taskMetricsButton(task,subscription){
 const remote=task.ratisRemote||task.ownerNodeId&&session?.nodeId&&task.ownerNodeId!==session.nodeId;
 if(remote&&!session?.ratisTaskCommands)return null;
 const path='/tasks/'+encodeURIComponent(task.id)+'/metrics';
 return window.RivomeshWorkspaceMetrics?.button(path,subscription?{subscription}:{},
  subscription?task.id+' · '+subscription:task.id,subscription?'subscription':'flow');
}
function taskDetailSections(root){
 const counts=new Map();
 return [...root.querySelectorAll('details')].map(section=>{
  const label=section.querySelector(':scope > summary')?.textContent||'';
  const scope=section.closest('[data-task-operation]')?.dataset.taskOperation||'';
  const key=JSON.stringify([scope,label]),position=counts.get(key)||0;
  counts.set(key,position+1);
  return {section,key:JSON.stringify([key,position])};
 });
}
function renderDetail(task){
 const root=$('task-detail');
 if(!task){delete root.dataset.renderedTask;root.replaceChildren(text('div',t('selectTask'),'empty'));return;}
 const sections=root.dataset.renderedTask===task.id
  ?new Map(taskDetailSections(root).map(({section,key})=>[key,section.open])):new Map();
 const sameTask=root.dataset.renderedTask===task.id;
 root.dataset.renderedTask=task.id;
 const body=text('div','','detail-body'),title=text('div','','detail-title'),heading=text('div');const products=text('div','','task-products task-detail-products');renderTaskProducts(products,task);if(products.childElementCount)heading.append(products);heading.append(text('h3',task.id),text('p',task.sourceCluster,'subtle'));if(task.createdBy)heading.append(text('p',t('createdBy')+': '+task.createdBy+' ('+t('ROLE_'+task.createdRole)+')','subtle'));
 const indicator=(sameTask&&root.querySelector('.detail-title > .task-status-badge'))||text('span','','task-status-badge');
 const progress=(sameTask&&root.querySelector('.task-detail-progress'))||taskProgressElement('task-detail-progress');
 const statusKey=taskStatusKey(task);
 renderTaskBadge(indicator,statusKey);renderTaskProgress(progress,task,statusKey);
 title.append(heading,indicator);body.append(title,progress);
 const actions=text('div','','detail-actions'),pending=task.operations.some(x=>x.status==='PENDING');
 const archived=task.desired==='ARCHIVED';
 const journalState=task.status.run_state;
 const maintenance=journalState==='MAINTENANCE';
 const clusterTask=globalTasks()||task.ratisRemote||session?.ratisTaskCommands;
 const requiresResume=['PAUSED','ERROR'].includes(journalState);
 const running=task.desired==='RUNNING'&&task.workerState==='RUNNING';
 const stopped=task.desired==='STOPPED'&&task.workerState==='STOPPED';
 const finished=task.workerState==='SNAPSHOT_DONE';
 const primary=requiresResume?'RESUME':running?'PAUSE':finished?null:'START';
 const blocked={START:finished||maintenance||running||requiresResume,STOP:stopped,
  PAUSE:finished||maintenance||task.desired==='PAUSED'||journalState==='PAUSED',
  RESUME:task.statusAvailable===false||!requiresResume};
 if(archived&&task.archivedAt)body.append(text('p',t('archivedAt')+' · '+new Date(task.archivedAt).toLocaleString()+'  '+t('archivedBy')+' · '+task.archivedBy,'subtle'));
 if(!task.configurationReadOnly)renderTaskArchival(actions,task,pending);
 const metricsHistory=taskMetricsButton(task);if(metricsHistory)actions.append(metricsHistory);
 if(!task.configurationReadOnly&&task.formatVersion===1&&task.revision&&can('TASK_CONFIG')&&(!globalTasks()||session?.ratisTaskCommands)){
  const structure=text('button',t('structureBrowser'),'quiet');
  structure.dataset.databaseStructure='';structure.onclick=()=>openDatabaseStructure(task);actions.append(structure);
 }
 if(!archived)for(const action of ['CHECK','START','STOP','PAUSE','RESUME']){
  const label=action==='STOP'&&task.workerSlotOccupied===false&&(finished||requiresResume||task.workerState==='START_BLOCKED')?'taskStopIntent':action==='STOP'&&clusterTask?'globalStop':action==='PAUSE'&&!clusterTask?'localPause':action.toLowerCase();
  const button=text('button',t(label),action===primary?'primary':'');
  button.dataset.taskAction=action;
  button.disabled=Boolean(task.configurationReadOnly)||!can('TASK_CONTROL')||pending||Boolean(blocked[action]);
  button.onclick=()=>command(task,action);actions.append(button);
 }
 const configure=text('button',t('configuration'),'quiet');
 configure.disabled=!can('TASK_CONFIG')||!window.RivomeshEditor;
 configure.onclick=()=>window.RivomeshEditor.open(task);
 actions.append(configure);
 if(!task.configurationReadOnly&&!configure.disabled&&task.revision){
  const exportYaml=text('button',t('configurationExport'),'quiet');
  exportYaml.id='task-export-yaml';
  exportYaml.onclick=()=>window.RivomeshEditor.downloadSaved(task,exportYaml);
  actions.append(exportYaml);
  if(!archived&&task.formatVersion===1&&can('ACCOUNT_ADMIN')){
   const addDestination=text('button',t('configurationAddDestination'),'quiet');
   addDestination.id='task-add-destination';
   addDestination.onclick=()=>window.RivomeshEditor.open(task,'addition');
   const reviewRoutes=text('button',t('configurationReviewRoutes'),'quiet');
   reviewRoutes.id='task-review-routes';
   reviewRoutes.onclick=()=>window.RivomeshEditor.open(task,'routes');
   const revisions=text('button',t('configurationRevisionReview'),'quiet');
   revisions.id='task-connection-revisions';
   revisions.onclick=()=>window.RivomeshEditor.open(task,'bindings');
   actions.append(addDestination,reviewRoutes,revisions);
  }
 }
 const handoff=archived?null:window.RivomeshHandoff?.button(task);
 if(handoff)actions.append(handoff);
 const released=task.workerSlotOccupied===false&&(finished||requiresResume||task.workerState==='START_BLOCKED');
 const scope=released?'taskSlotReleased':task.ratisRemote||session?.ratisTaskCommands?'ratisTaskScope':globalTasks()?'globalScope':'scope';
 body.append(actions,text('div',t(scope),'callout'));
 if(task.ownerNodeId)body.append(text('p',t('ownerNode')+': '+task.ownerNodeId+' · '+t(task.ownerState||'UNKNOWN'),'callout'));
 if(task.ownerObservedAt)body.append(text('p',t('ownerObserved')+': '+new Date(task.ownerObservedAt).toLocaleString(),'subtle'));
 if(task.configurationPending)body.append(text('p',t('configurationPending'),'callout warning'));
 if(task.configurationProjectionPending)body.append(text('p',t('CONFIG_PROJECTION_PENDING'),'callout warning'));
 if(task.gaussDnRiskAcceptedAt)body.append(text('p',t('gaussDnRiskActive'),'callout warning'));
 if(maintenance){
  const code=task.status.error_code?.startsWith('DM_TARGET_MIGRATION_')
   ?'DM_TARGET_MIGRATION_ACTIVE':'CLICKHOUSE_DATA_MAINTENANCE_ACTIVE';
  const guidance=text('div','','callout warning');
  const instructions=text('button',t('operationsGuide'),'quiet');
  instructions.type='button';
  instructions.id='maintenance-operations';
  instructions.onclick=()=>openOperationsGuide(code==='DM_TARGET_MIGRATION_ACTIVE'?'operations-migration':'operations-analytical');
  guidance.append(text('p',t(code)),instructions);
  body.append(guidance);
 }
 const startup=!archived&&workerStartupNotice(task);
 if(startup)body.append(startupNoticeCard(startup));
 const faultShown=(hasGaussCnDnPermissionFault(task)||!archived&&startup?.state!=='START_BLOCKED')&&renderPipelineFault(body,task);
 if(!faultShown&&task.formatVersion===1&&can('TASK_CONFIG'))body.append(workerDiagnosticsButton(task));
 if(task.status.hasSourceExclusions){
  const gap=text('section','','callout warning');
  gap.append(text('p',t('sourceExclusionOpen')));
  if(can('TASK_CONFIG')){
   const view=text('button',t('viewCaptureExclusions'),'quiet');
   view.onclick=()=>openCaptureExclusions(task);
   gap.append(view);
  }
  body.append(gap);
 }
 if(task.problem)body.append(text('div',task.problem==='NOT_INITIALIZED'?t('uninitialized'):(task.statusAvailable?'':t('stale')+' ')+explain(task.problem),'callout warning'));
 if(task.journalMigrationAction&&can('TASK_CONFIG')){
  const migration=text('details','','callout warning');
  const local=task.journalMigrationAction==='MIGRATE_LOCAL_JOURNAL';
  const apply=text('button',t(local?'localJournalMigrationApply':'journalMigrationApply'),'quiet');
  apply.dataset.journalMigration='';apply.disabled=pending;
  apply.onclick=()=>command(task,task.journalMigrationAction);
  migration.append(text('summary',t(task.journalMigrationAction.toLowerCase())),text('p',t(local?'localJournalMigrationOffline':'journalMigrationOffline')),apply);
  body.append(migration);
 }
 renderTaskStatus(body,task);if(task.formatVersion===1)renderTaskFlow(body,task);if(task.formatVersion===1&&task.status.maxBytes){const used=Number(task.status.pendingBytes||0)+Number(task.status.snapshotBytes||0)+Number(task.status.identityBytes||0),quota=Number(task.status.maxBytes),storage=text('section','','callout'+(used/quota>.8?' warning':'')),progress=document.createElement('progress');progress.max=quota;progress.value=used;progress.setAttribute('aria-label',t('journal'));storage.append(text('strong',t('journal')+': '+formatStorage(used)+' / '+formatStorage(quota)),progress,text('p',t('journalUsageHelp')));body.append(storage);}
 if(task.status.tables?.length){const table=text('table'),head=text('tr');['table',task.formatVersion===1?'sourceSnapshotRows':'copied','snapshot'].forEach(x=>head.append(text('th',t(x))));table.append(head);task.status.tables.forEach(row=>{const tr=text('tr');tr.append(text('td',row.table),text('td',Number(row.copiedRows).toLocaleString()),text('td',t(row.done?'complete':'pending')));table.append(tr);});if(task.formatVersion===1)body.append(text('p',t('sourceSnapshotHelp'),'subtle'));body.append(table);if(Number(task.status.table_count)>task.status.tables.length)body.append(text('p',t('tablePreview')+task.status.tables.length+' / '+task.status.table_count,'subtle'));}
 renderSubscriptions(body,task,pending||archived);
 if(can('TASK_CONFIG'))renderOracleStartCut(body,task);
 const details=text('details');
 details.append(text('summary',t('position')),text('pre',JSON.stringify(task.status,null,2)));
 body.append(details,text('h2',t('history')));
 renderTaskHistory(body,task,pending);
 if(!archived){window.RivomeshValidation?.render(body,task,pending);window.RivomeshRecovery?.render(body,task);}
 for(const {section,key} of taskDetailSections(body)){
  if(sections.has(key))section.open=sections.get(key);
 }
 root.replaceChildren(body);
}

Object.assign(messages.zh,{checkDetailsNode:'核查节点'});
Object.assign(messages.en,{checkDetailsNode:'Checking node'});
function formatStorage(bytes){
 return window.RivomeshConnectionMetrics?.formatQuantity(bytes,'bytes')||bytes+' B';
}
function renderTaskHistory(body,task,pending){
 const history=text('div','','history');
 for(const op of task.operations.slice(-8).reverse()){
  const row=text('div');if(op.id)row.dataset.taskOperation=op.id;
  const actor=op.actorId?' · '+op.actorId+' ('+t('ROLE_'+op.actorRole)+')':'';
  row.append(text('span',t(op.action.toLowerCase())+' · '+(op.code?explain(op.code):op.status)+actor),badge(op.status));
  if(op.deliveryStatus&&op.deliveryStatus!==op.status)row.append(badge(op.deliveryStatus));
  const check=op.result?.checkExecution;
  if(op.action==='CHECK'&&check?.nodeId&&check.observedAt){
   const time=text('time',new Date(check.observedAt).toLocaleString());
   time.dateTime=check.observedAt;
   const observation=text('div','','subtle check-observation');
   observation.append(t('checkDetailsNode')+' · ',text('code',check.nodeId),' · ',time);
   row.append(observation);
  }
  for(const detail of [window.RivomeshRecovery?.receiptAction?.(task,op),renderIndexPreview(op.result),renderGaussDistributionReview(op.result),
   renderTableRoutes(op.result),renderProjection(op.result)])if(detail)row.append(detail);
  if(op.result&&Object.keys(op.result).length){
   const details=text('details');
   details.append(text('summary',t('operationDetails')),text('pre',JSON.stringify(maskPlan(op.result),null,2)));
   row.append(details);
  }
  const plan=op.result?.exclusionPlan;
  if(plan&&op.action==='CAPTURE_RETAIN'&&op.status==='SUCCEEDED'&&task.statusAvailable&&task.status.run_state==='ERROR'
   &&task.status.error_count===plan.errorGeneration&&!pending&&can('TASK_CONFIG')){
   const review=text('button',t('reviewCaptureExclusion'),'quiet');
   review.onclick=()=>openCaptureExclusion(task,plan);
   row.append(review);
  }
  if(op.failureEvidenceId&&op.status==='SUCCEEDED'&&session?.recoveryReview&&can('TASK_CONFIG')){
   const review=text('button',t('viewFailureEvidence'),'quiet');
   review.onclick=()=>openFailureEvidence(task,op.failureEvidenceId);
   row.append(review);
  }
  history.append(row);
 }
 body.append(history);
}
async function command(task,action,subscription){
 try{
  const result=await api('/tasks/'+encodeURIComponent(task.id)+'/actions',{
   method:'POST',headers:{'Content-Type':'application/json','X-Request-ID':requestId()},
   body:JSON.stringify({action,expectedRevision:task.revision,
    errorCount:subscription?subscription.errorGeneration:(task.status.error_count??-1),
    ...(subscription?{subscriptionId:subscription.id}:{}),
    ...(task.ratisRemote&&task.ownerNodeId?{expectedOwnerNodeId:task.ownerNodeId}:{})})
  });
  notify(t('accepted'));await refresh();
  return result;
 }catch(error){notify(error.message);await refresh();}
}
Object.assign(messages.zh,{adapterRecoverySkip:'跳过事务',adapterRecoveryCompensation:'前镜像补偿',adapterRecoveryRebuild:'重建',adapterRecovery_REVIEWED_LOCAL_TRANSACTION:'需审阅的本地事务',adapterRecovery_REVIEWED_BEFORE_IMAGES:'使用已审阅的前镜像',adapterRecovery_MANUAL_NEW_BASELINE:'人工规划新基线',adapterRecovery_UNAVAILABLE:'不可用'});
Object.assign(messages.en,{adapterRecoverySkip:'Skip transaction',adapterRecoveryCompensation:'Compensation',adapterRecoveryRebuild:'Rebuild',adapterRecovery_REVIEWED_LOCAL_TRANSACTION:'Reviewed local transaction',adapterRecovery_REVIEWED_BEFORE_IMAGES:'Reviewed before-images',adapterRecovery_MANUAL_NEW_BASELINE:'Plan a new baseline manually',adapterRecovery_UNAVAILABLE:'Unavailable'});
Object.assign(messages.zh,{
 adapterVerification_LOCAL_MULTI_CONTAINER:'本机多容器验收。使用原持久化数据恢复后，积压消息补发并可消费。',
 adapterVerification_LOCAL_DOCKER_AMD64:'首版功能已通过本机 Docker linux/amd64 验收。宿主机为 ARM64，容器以模拟方式运行。',
 adapterRecoveryReceipt:'故障回执',adapterRecoveryNotice:'缺口通知',
 adapterRecovery_NATIVE_KAFKA_PRECEDING_COMMIT:'Kafka 原生前序 COMMIT',
 adapterRecovery_NATIVE_MATERIALIZED_PRECEDING_COMMIT:'分析目标原生前序 COMMIT',
 adapterRecovery_NATIVE_BROKER_PRECEDING_COMMIT:'消息代理原生前序 COMMIT',
 adapterRecovery_OPTIONAL_RABBIT_RECEIPT_STREAM:'可选 RabbitMQ 回执流',
 rabbitReceiptStream:'启用 RabbitMQ 回执流',rabbitAdmin:'RabbitMQ 管理 API 地址',
 adapterRecovery_MANAGED_PHYSICAL_KAFKA:'托管 Kafka 物理 Topic 审批发送',
 reviewMaterializedReceipt:'核对目标回执',materializedReceiptVerified:'已核对故障前最近一笔已确认回执。',
 publicationRejectedBeforeSend:'当前发布日志记录了发送前拒绝。',
 publicationSendAttempted:'当前发布日志记录了发送尝试。需核对 Broker 的实际状态。',
 publicationNoAttemptEvidence:'当前发布日志没有这笔事务的发送阶段记录。',
 materializedReceiptSequence:'已确认序列',materializedReceiptDigest:'原生回执摘要'
});
Object.assign(messages.en,{
 adapterVerification_LOCAL_MULTI_CONTAINER:'Local multi-container verification. After recovery with the original data, consumers receive the retained backlog.',
 adapterVerification_LOCAL_DOCKER_AMD64:'First-release functional verification in local Docker. The ARM64 host ran linux/amd64 containers under emulation.',
 adapterRecoveryReceipt:'Failure receipt',adapterRecoveryNotice:'Gap notice',
 adapterRecovery_NATIVE_KAFKA_PRECEDING_COMMIT:'Native Kafka preceding COMMIT',
 adapterRecovery_NATIVE_MATERIALIZED_PRECEDING_COMMIT:'Native analytical preceding COMMIT',
 adapterRecovery_NATIVE_BROKER_PRECEDING_COMMIT:'Native broker preceding COMMIT',
 adapterRecovery_OPTIONAL_RABBIT_RECEIPT_STREAM:'Optional RabbitMQ receipt stream',
 rabbitReceiptStream:'Enable RabbitMQ receipt stream',rabbitAdmin:'RabbitMQ management API URL',
 adapterRecovery_MANAGED_PHYSICAL_KAFKA:'Approved dispatch to a managed physical Kafka Topic',
 reviewMaterializedReceipt:'Check destination receipt',materializedReceiptVerified:'Verified the exact receipt preceding the failure.',
 publicationRejectedBeforeSend:'The publication journal records a rejection before send.',
 publicationSendAttempted:'The publication journal records a send attempt. Check the actual broker state.',
 publicationNoAttemptEvidence:'The publication journal has no send stage recorded for this transaction.',
 materializedReceiptSequence:'Acknowledged sequence',materializedReceiptDigest:'Native receipt digest'
});
const mysqlVariantProducts=new Set(['POLARDB','MARIADB','PERCONA_SERVER','TIDB']);
const catalogSnapshotProducts=new Set([...mysqlVariantProducts,'OCEANBASE','DORIS','CLICKHOUSE','GBASE_8A','HIVE','STARROCKS','MONGODB','HBASE','OPENSEARCH','QDRANT','APACHE_AGE','PARQUET']);
const catalogSnapshotProduct=product=>catalogSnapshotProducts.has(product)||Boolean(providedFile(product));
const mppTargets=new Set(['GREENPLUM','CLOUDBERRY']);
Object.assign(messages.zh,{
 mountedFileReachable:'数据集可访问',mountedFileEndpoint:'挂载数据集地址',mountedFileEndpointHelp:'使用示例地址格式，并核对数据集目录已挂载到执行节点。无需账号或凭据。',
 mountedFileSelected:'源文件范围',mountedFileSourceHelp:'在挂载目录中勾选要同步的文件。同步模式为仅全量，源文件在任务期间须保持原样。',
 mountedFileTargetPrefix:'文件名前缀',mountedFileTargetHelp:'选择带主键的 PostgreSQL 表。每张表的全量文件完成后发布。',
 NATIVE_SNAPSHOT_PROVIDER_NOT_INSTALLED:'请在控制器和执行节点安装原生全量连接器，再重启相应进程。',
 SNAPSHOT_FILE_PROVIDER_NOT_INSTALLED:'请在控制器和执行节点安装此文件连接器并重启。',
 SNAPSHOT_FILE_CREDENTIAL_UNSUPPORTED:'挂载文件连接无需填写账号或凭据。',
 SNAPSHOT_FILE_TARGET_PREFIX_REQUIRED:'请选择一个源 Schema，并输入以小写字母开头的文件名前缀。',
 SNAPSHOT_FILE_WORKSPACE_SELECT_REQUIRED:'请输入对单个文件的 SELECT * FROM 文件名，或用 files 操作列出文件。',
 flowFileReceipt:'文件发布回执',ATOMIC_FILE_PUBLICATION:'全量文件原子发布',
 SNAPSHOT_FILE_ENDPOINT_INVALID:'请按示例填写执行节点挂载的数据集地址。',
 SNAPSHOT_FILE_DATASET_NOT_ACCESSIBLE:'无法访问数据集目录。请检查执行节点的挂载路径和目录读写权限。',
 SNAPSHOT_FILE_FILE_NOT_VISIBLE:'当前数据集目录中找不到该文件。请核对原文件和挂载路径。',
 SNAPSHOT_FILE_SOURCE_FILE_CHANGED:'源文件内容已变化。请恢复任务读取的原文件后重试。',
 SNAPSHOT_FILE_TARGET_FILE_EXISTS:'目标文件已存在。新任务请选用不同的文件名前缀。',
 SNAPSHOT_FILE_TARGET_FILE_CHANGED:'目标文件内容与回执不一致。请检查挂载目录并恢复原文件。',
 SNAPSHOT_FILE_TARGET_PRIMARY_KEY_REQUIRED:'请选择带主键的源表再导出。',
 progress_FILE_PUBLISHED:'目标文件已发布并记录回执。'
});
Object.assign(messages.en,{
 mountedFileReachable:'Dataset accessible',mountedFileEndpoint:'Mounted dataset address',mountedFileEndpointHelp:'Follow the example address and verify that the dataset directory is mounted on the executor. Leave credentials blank.',
 mountedFileSelected:'Source files',mountedFileSourceHelp:'Select files in the mounted dataset. This is a full snapshot, so keep the original files unchanged during the task.',
 mountedFileTargetPrefix:'Filename prefix',mountedFileTargetHelp:'Select PostgreSQL tables with primary keys. Each file is published after its full snapshot completes.',
 NATIVE_SNAPSHOT_PROVIDER_NOT_INSTALLED:'Install the native snapshot connector on the controller and execution node, then restart those processes.',
 SNAPSHOT_FILE_PROVIDER_NOT_INSTALLED:'Install this file connector on the controller and execution node, then restart.',
 SNAPSHOT_FILE_CREDENTIAL_UNSUPPORTED:'Mounted file connections use no credentials.',
 SNAPSHOT_FILE_TARGET_PREFIX_REQUIRED:'Choose one source schema and enter a filename prefix beginning with a lowercase letter.',
 SNAPSHOT_FILE_WORKSPACE_SELECT_REQUIRED:'Enter SELECT * FROM filename against a single file or use the files operation.',
 flowFileReceipt:'File publication receipt',ATOMIC_FILE_PUBLICATION:'Atomic file publication',
 SNAPSHOT_FILE_ENDPOINT_INVALID:'Use the example address format for a dataset mounted on the executor.',
 SNAPSHOT_FILE_DATASET_NOT_ACCESSIBLE:'The dataset directory is inaccessible. Check the mount and directory permissions on the executor.',
 SNAPSHOT_FILE_FILE_NOT_VISIBLE:'The dataset does not contain this file. Check the original file and mount.',
 SNAPSHOT_FILE_SOURCE_FILE_CHANGED:'The source file changed. Restore the original file and retry.',
 SNAPSHOT_FILE_TARGET_FILE_EXISTS:'The destination file already exists. Use a distinct filename prefix for a new task.',
 SNAPSHOT_FILE_TARGET_FILE_CHANGED:'The destination file differs from its receipt. Check the mount and restore the original file.',
 SNAPSHOT_FILE_TARGET_PRIMARY_KEY_REQUIRED:'Select source tables with primary keys for export.',
 progress_FILE_PUBLISHED:'The destination file was published and acknowledged.'
});
Object.assign(messages.zh,{
 MPP_WRITABLE_UTF8_COORDINATOR_REQUIRED:'请选择支持写入的 UTF-8 协调节点连接。',
 MPP_WRITER_VERSION_UNSUPPORTED:'目标端和日志库目前已验收 Greenplum 6.25.3 与 Cloudberry 2.2.0。',
 MPP_TARGET_PROFILE_UNSUPPORTED:'请选择 PostgreSQL 源端，使用仅全量或全量和增量模式，业务唯一索引转为普通索引。'
});
Object.assign(messages.en,{
 MPP_WRITABLE_UTF8_COORDINATOR_REQUIRED:'Use a writable UTF-8 coordinator connection.',
 MPP_WRITER_VERSION_UNSUPPORTED:'Greenplum 6.25.3 and Cloudberry 2.2.0 are qualified as destinations and journal databases.',
 MPP_TARGET_PROFILE_UNSUPPORTED:'Use a PostgreSQL source, choose snapshot or snapshot and incremental, and convert business unique indexes to ordinary indexes.'
});

const analyticalAdapters=new Set(['CLICKHOUSE','DORIS','HIVE','GBASE_8A','STARROCKS']);
const messagingAdapters=new Set(['EMQX','IBM_MQ','ACTIVEMQ_ARTEMIS','ACTIVEMQ_CLASSIC','KAFKA','NATS_JETSTREAM','PULSAR','RABBITMQ',
 'RABBITMQ_QUEUE','RABBITMQ_STREAM','REDIS_STREAMS','ROCKETMQ']);
let adapterCategory='ALL';
let renderedAdapterView=[];
const adapterStatusOrder=['AVAILABLE','VERIFIED','PARTIALLY_VERIFIED','EXPERIMENTAL','PLANNED','ASSESSMENT'];
function adapterCategoryOf(id){
 if(analyticalAdapters.has(id))return 'ANALYTICAL';
 if(id==='REDIS')return 'NOSQL';
 if(messagingAdapters.has(id))return 'MESSAGING';
 return 'RELATIONAL';
}
function roadmapMark(candidate,name){
 const classes=['connection-mark'];
 if(candidate.wide)classes.push('connection-mark-wide');
 if(candidate.onDark)classes.push('adapter-mark-dark');
 if(candidate.mark)classes.push('adapter-assessment-icon');
 const link=text(candidate.website?'a':'span','',classes.join(' '));
 if(candidate.website){
  link.href=candidate.website;link.target='_blank';link.rel='noopener noreferrer';
  link.setAttribute('aria-label',t('connectionOpenSite')+' · '+name);
 }
 const fillMark=()=>{
  const label=text('span',candidate.mark||name,candidate.mark?'adapter-assessment-mark':'adapter-format-mark');
  label.setAttribute('aria-hidden','true');
  link.replaceChildren(label);
 };
 if(candidate.icon){
  const logo=text('img','');
  logo.src='/brand/'+(candidate.icon.startsWith('assessments/')?candidate.icon:'connections/'+candidate.icon);
  logo.alt='';logo.loading='lazy';
  if(candidate.mark)logo.addEventListener('error',fillMark,{once:true});
  link.append(logo);
 }else fillMark();
 return link;
}
function selectAdapterCategory(category){
 adapterCategory=category;
 $('adapter-category-select').value=category;
 for(const button of $('adapter-category-filter').querySelectorAll('button'))
  button.setAttribute('aria-pressed',String(button.dataset.adapterFilter===category));
}
for(const button of $('adapter-category-filter').querySelectorAll('button')){
 const option=document.createElement('option');
 option.value=button.dataset.adapterFilter;
 option.dataset.i18n=button.dataset.i18n;
 $('adapter-category-select').append(option);
}
$('adapter-category-select').addEventListener('change',event=>{
 selectAdapterCategory(event.target.value);
 renderAdapters();
});
$('adapter-category-filter').addEventListener('click',event=>{
 const filter=event.target.closest('button[data-adapter-filter]');
 if(!filter||filter.dataset.adapterFilter===adapterCategory)return;
 selectAdapterCategory(filter.dataset.adapterFilter);
 renderAdapters();
});
$('adapter-search').addEventListener('input',()=>renderAdapters());
$('adapter-status-filter').addEventListener('change',()=>renderAdapters());
$('adapter-role-filter').addEventListener('change',()=>renderAdapters());
$('adapter-clear-filters').addEventListener('click',()=>{
 selectAdapterCategory('ALL');
 $('adapter-search').value='';
 $('adapter-status-filter').value='ALL';
 $('adapter-role-filter').value='ALL';
 renderAdapters();
 $('adapter-search').focus();
});
Object.assign(messages.zh,{
 adapterCategory:'产品分类',adapterCategory_ALL:'全部',adapterCategory_RELATIONAL:'关系数据库',
 adapterCategory_ANALYTICAL:'分析数据库',adapterCategory_NOSQL:'NoSQL 数据库',adapterCategory_MESSAGING:'消息系统',
 adapterCategory_GRAPH:'图数据库',adapterCategory_SEARCH:'搜索与索引',adapterCategory_VECTOR:'向量与 AI 存储',adapterCategory_LAKEHOUSE:'湖仓与文件',
 adapterCategory_TIMESERIES:'时序数据库',adapterCategory_API:'API 与网络协议',adapterCategory_SAAS:'企业应用与 SaaS',
 adapterCategory_IOT:'工业互联网与物联网',adapterCategory_OBSERVABILITY:'日志与可观测性',
 adapterSearch:'搜索连接器',adapterStatus:'状态',adapterRole:'角色',adapterAllStatuses:'全部状态',adapterAllRoles:'全部角色',
 adapterClearFilters:'清除筛选',adapterNoMatch:'没有符合筛选条件的连接器。',ASSESSMENT:'评估中',
 adapterCount:'连接器数',adapterRoadmapGuide:'连接器评估说明',
 adapterConnectionSetup:'连接配置',adapterSqlWorkspace:'SQL 工作区',adapterTaskJournal:'同步日志存储',
 adapterExternalJournal:'此产品作为日志库',adapterExternalJournalUnavailable:'请在任务中选择本地持久卷或独立事务日志库。',adapterUnsupported:'不支持'
});
Object.assign(messages.en,{
 adapterCategory:'Product category',adapterCategory_ALL:'All',adapterCategory_RELATIONAL:'Relational databases',
 adapterCategory_ANALYTICAL:'Analytics databases',adapterCategory_NOSQL:'NoSQL databases',adapterCategory_MESSAGING:'Messaging',
 adapterCategory_GRAPH:'Graph databases',adapterCategory_SEARCH:'Search and indexing',adapterCategory_VECTOR:'Vector and AI storage',adapterCategory_LAKEHOUSE:'Lakehouse and files',
 adapterCategory_TIMESERIES:'Time-series databases',adapterCategory_API:'APIs and network protocols',adapterCategory_SAAS:'Enterprise applications and SaaS',
 adapterCategory_IOT:'Industrial IoT',adapterCategory_OBSERVABILITY:'Logs and observability',
 adapterSearch:'Search connectors',adapterStatus:'Status',adapterRole:'Role',adapterAllStatuses:'All statuses',adapterAllRoles:'All roles',
 adapterClearFilters:'Clear filters',adapterNoMatch:'No connectors match your filters.',ASSESSMENT:'Under evaluation',
 adapterCount:'Connectors',adapterRoadmapGuide:'Connector evaluation notes',
 adapterConnectionSetup:'Connection setup',adapterSqlWorkspace:'SQL workspace',adapterTaskJournal:'Sync journal storage',
 adapterExternalJournal:'This product as the journal database',adapterExternalJournalUnavailable:'Choose a local persistent volume or a separate transactional journal database when configuring the task.',adapterUnsupported:'Unsupported'
});
Object.assign(messages.zh,{
 adapterConnectionSetup:'连接参数与测试',adapterTaskJournal:'任务同步日志存储',adapterExternalJournal:'此产品作为日志库',
 adapterVerification_LOCAL_DATABASES:'已在本地原生数据库环境验收。',
 adapterExternalJournalVerified:'此任务可选本地持久卷或已验证的独立 PostgreSQL 日志库。',
 adapterExternalJournalUnavailable:'此任务可选本地持久卷或受支持的独立事务日志库。',
 hbaseSourceRequirements:'选择 HBase 2.6 REST 连接和源表，暂停源表写入后执行全量。同步最新可见单元格到 PostgreSQL，保留二进制行键、列名、值和单元格时间戳。',
 hbaseSourceNamespaces:'已选 HBase 命名空间',hbaseRestEndpoint:'HBase REST 地址',
 hanaSourceDatabase:'SAP HANA 租户数据库',
 hanaSnapshotRequirements:'实验性全量。选择 SAP HANA 租户和普通业务表，目标使用 PostgreSQL。此链路待 SAP HANA 实库验收。',
 SAP_HANA_SOURCE_POSTGRESQL_SNAPSHOT_REQUIRED:'请选择 PostgreSQL 目标，使用仅全量及缺失时创建表结构。',
 SAP_HANA_SOURCE_DATABASE_CHANGED:'连接打开的 SAP HANA 租户与任务选择不一致，请核对地址和租户。',
 SAP_HANA_SOURCE_IDENTITY_UNAVAILABLE:'请核对源端账号读取 SYS.M_DATABASE 的权限。',
 SAP_HANA_SOURCE_TIMESTAMP_PRECISION_UNSUPPORTED:'源表包含超过 PostgreSQL 六位小数精度的时间戳。请改选表。',
 HBASE_SOURCE_SELECTION_REQUIRED:'请从目录勾选要同步的 HBase 表。',
 HBASE_SOURCE_POSTGRESQL_SNAPSHOT_REQUIRED:'请选择 PostgreSQL 目标，使用仅全量及缺失时创建表结构。',
 HBASE_SOURCE_26_REQUIRED:'请选择 HBase 2.6 REST 服务，并核对连接中设置的预期版本。',
 HBASE_SOURCE_PERMISSION_DENIED:'请核对 HBase REST 账号和源表的目录、读取及扫描权限。',
 HBASE_SOURCE_OBJECT_OR_CURSOR_UNAVAILABLE:'源表或扫描游标不可用。请核对表名以及 REST 连接是否固定到同一服务实例。',
 HBASE_SOURCE_ROW_LIMIT:'行键超过 2 KiB，或单行编码后的单元格超过 512 KiB。请改选符合上限的表。',
 HBASE_SOURCE_RESPONSE_LIMIT:'HBase REST 扫描批次超过 4 MiB。请改选符合上限的表。',
 HBASE_SOURCE_CONNECTION_RETRY:'请核对执行节点到 HBase REST 的连通性，以及服务响应时间。'
});
Object.assign(messages.en,{
 adapterConnectionSetup:'Connection settings and test',adapterTaskJournal:'Task sync journal storage',
 adapterVerification_LOCAL_DATABASES:'Verified with native database engines in a local environment.',
 adapterExternalJournalVerified:'Tasks support a local persistent volume or a verified separate PostgreSQL journal database.',
 hbaseSourceRequirements:'Select an HBase 2.6 REST connection and source tables. Quiesce source writes for the full load. PostgreSQL receives the latest visible cells, preserving binary row keys, columns, values and cell timestamps.',
 hbaseSourceNamespaces:'Selected HBase namespaces',hbaseRestEndpoint:'HBase REST endpoint',
 hanaSourceDatabase:'SAP HANA tenant database',
 hanaSnapshotRequirements:'Experimental full load. Select a SAP HANA tenant and ordinary business tables, and use PostgreSQL as the destination. Native SAP HANA verification is pending.',
 SAP_HANA_SOURCE_POSTGRESQL_SNAPSHOT_REQUIRED:'Choose PostgreSQL with Snapshot only and Create if missing.',
 SAP_HANA_SOURCE_DATABASE_CHANGED:'The SAP HANA connection opened a different tenant than selected. Check the endpoint and tenant.',
 SAP_HANA_SOURCE_IDENTITY_UNAVAILABLE:'Check the source account’s access to SYS.M_DATABASE.',
 SAP_HANA_SOURCE_TIMESTAMP_PRECISION_UNSUPPORTED:'A source timestamp exceeds the six fractional digits supported by PostgreSQL. Select a different table.',
 HBASE_SOURCE_SELECTION_REQUIRED:'Select HBase tables from the live catalog.',
 HBASE_SOURCE_POSTGRESQL_SNAPSHOT_REQUIRED:'Choose PostgreSQL with Snapshot only and Create if missing.',
 HBASE_SOURCE_26_REQUIRED:'Select HBase 2.6 REST and verify the connection’s expected version.',
 HBASE_SOURCE_PERMISSION_DENIED:'Check the HBase REST account and its catalog, table read and scanner permissions.',
 HBASE_SOURCE_OBJECT_OR_CURSOR_UNAVAILABLE:'The source table or scanner is unavailable. Verify the table name and ensure the REST URL reaches the same service instance throughout the scan.',
 HBASE_SOURCE_ROW_LIMIT:'A row key exceeds 2 KiB or a row exceeds 512 KiB after cell encoding. Select tables within these limits.',
 HBASE_SOURCE_RESPONSE_LIMIT:'An HBase REST scanner batch exceeded 4 MiB. Select tables within this limit.',
 HBASE_SOURCE_CONNECTION_RETRY:'Check the executor’s network access to the HBase REST endpoint and the service response time.'
});
Object.assign(messages.zh,{
 adapterJournalConnection:'独立日志库连接',openSearchEndpoint:'OpenSearch REST 地址',
 openSearchTargetPrefix:'索引别名前缀',openSearchSelectedIndices:'源索引范围',
 openSearchSourceRequirements:'选择 OpenSearch 2.19 REST 连接和实体索引。全量写入 PostgreSQL，保留原始文档 ID 与 JSON。',
 openSearchTargetHint:'使用 PostgreSQL 的 doc_id 文本主键和非空 document JSONB 列。按源端要求设置发布及完整行镜像。全量封存后通过「前缀__表名」查询。',
 OPENSEARCH_TARGET_DOCUMENT_TABLE_REQUIRED:'目标需要两个字段，doc_id（文本主键）和 document（非空 JSONB 对象）。',
 OPENSEARCH_TARGET_PREFIX_REQUIRED:'请输入 1–31 位的索引前缀，使用小写字母开头，后续仅允许小写字母和数字。',
 OPENSEARCH_SOURCE_CONCRETE_INDEX_REQUIRED:'请选择启用 _source 的实体索引。',
 OPENSEARCH_TARGET_ALIAS_IN_USE:'该别名已被其他索引占用。请使用新的独立前缀。',
 OPENSEARCH_TARGET_NAMESPACE_IN_USE:'该索引前缀已由其他任务占用。请核对任务归属或使用新前缀。',
 OPENSEARCH_PERMISSION_DENIED:'请核对 REST 账号以及索引目录、读写和发布别名权限。',
 OPENSEARCH_219_REQUIRED:'请选择 OpenSearch 2.19 的 REST 地址。',
 OPENSEARCH_WORKSPACE_SELECT_REQUIRED:'请输入一条带 FROM 的只读 SELECT。可以使用 WHERE、GROUP BY、ORDER BY 或 LIMIT。',
 OPENSEARCH_WORKSPACE_INDEX_REQUIRED:'请指定一个实体索引或业务别名。带连字符的名称需要双引号或反引号。',
 OPENSEARCH_BULK_DOCUMENT_REJECTED:'目标拒绝了批量写入中的文档。请检查字段类型和索引映射。'
});
Object.assign(messages.en,{
 adapterJournalConnection:'Separate journal database connection',openSearchEndpoint:'OpenSearch REST endpoint',
 openSearchTargetPrefix:'Index alias prefix',openSearchSelectedIndices:'Source index scope',
 openSearchSourceRequirements:'Select an OpenSearch 2.19 REST connection and concrete indexes. The full load to PostgreSQL preserves document IDs and original JSON.',
 openSearchTargetHint:'Use PostgreSQL tables with a doc_id text primary key and a non-null document JSONB column. Configure the publication and full replica identity. After the full load, query prefix__table.',
 OPENSEARCH_TARGET_DOCUMENT_TABLE_REQUIRED:'Choose tables with a doc_id text primary key and a non-null document JSONB object.',
 OPENSEARCH_TARGET_PREFIX_REQUIRED:'Enter 1–31 lowercase letters or digits, starting with a letter.',
 OPENSEARCH_SOURCE_CONCRETE_INDEX_REQUIRED:'Select a concrete index with _source enabled.',
 OPENSEARCH_TARGET_ALIAS_IN_USE:'The alias is used by a different index. Use a separate prefix.',
 OPENSEARCH_TARGET_NAMESPACE_IN_USE:'Another task owns this prefix. Verify ownership or use a new prefix.',
 OPENSEARCH_PERMISSION_DENIED:'Check the REST account’s catalog, index and alias privileges.',
 OPENSEARCH_219_REQUIRED:'Choose an OpenSearch 2.19 REST endpoint.',
 OPENSEARCH_WORKSPACE_SELECT_REQUIRED:'Enter one read-only SELECT with FROM. WHERE, GROUP BY, ORDER BY and LIMIT are supported.',
 OPENSEARCH_WORKSPACE_INDEX_REQUIRED:'Choose one concrete index or business alias. Quote hyphenated names.',
 OPENSEARCH_BULK_DOCUMENT_REJECTED:'OpenSearch rejected a document in the bulk request. Review field types and index mappings.'
});
Object.assign(messages.zh,{
 qdrantEndpoint:'Qdrant REST 地址',qdrantTargetPrefix:'集合别名前缀',qdrantSelectedCollections:'已选向量集合',
 qdrantDimensions:'向量维度（1–4096）',qdrantSourceRequirements:'选择 Qdrant 1.16 单节点的稠密 Dot 集合。暂停集合写入后全量到 PostgreSQL，保留向量、ID 和载荷。',
 qdrantTargetHint:'PostgreSQL 源表包含文本主键 point_id、非空 JSONB vector 和 payload。指定维度后全量写入 Dot 集合，通过前缀__表名查询。',
 QDRANT_TARGET_PREFIX_REQUIRED:'请选择一个源 Schema，并使用小写字母开头、只含小写字母和数字的别名前缀。',
 QDRANT_TARGET_VECTOR_TABLE_REQUIRED:'请选择具有 point_id 文本主键、vector 和 payload 非空 JSONB 列的表。',
 QDRANT_DENSE_DOT_COLLECTION_REQUIRED:'请选择单一稠密 Float32 向量且距离度量为 Dot 的集合。',
 QDRANT_VECTOR_DIMENSION_MISMATCH:'数据中的向量维度与目标设置不一致。',
 QDRANT_PERMISSION_DENIED:'请核对连接用途保存的 Qdrant API Key 和操作权限。'
});
Object.assign(messages.en,{
 qdrantEndpoint:'Qdrant REST endpoint',qdrantTargetPrefix:'Collection alias prefix',qdrantSelectedCollections:'Selected vector collections',
 qdrantDimensions:'Vector dimensions (1–4096)',qdrantSourceRequirements:'Select dense Dot collections on standalone Qdrant 1.16. Quiesce writes for the PostgreSQL full load, preserving vectors, IDs and payloads.',
 qdrantTargetHint:'Use PostgreSQL tables with a point_id text primary key and non-null vector and payload JSONB columns. Set dimensions, then query prefix__table after the Dot collection is published.',
 QDRANT_TARGET_PREFIX_REQUIRED:'Select one source schema and a lowercase alphanumeric alias prefix starting with a letter.',
 QDRANT_TARGET_VECTOR_TABLE_REQUIRED:'Use a point_id text primary key and non-null vector and payload JSONB columns.',
 QDRANT_DENSE_DOT_COLLECTION_REQUIRED:'Choose one dense Float32 vector per point with the Dot distance metric.',
 QDRANT_VECTOR_DIMENSION_MISMATCH:'A vector does not match the configured destination dimensions.',
 QDRANT_PERMISSION_DENIED:'Check the saved role’s Qdrant API key and permissions.'
});
Object.assign(messages.zh,{
 ageTargetGraph:'目标图名称',ageSelectedGraphs:'已选源图',
 ageSourceRequirements:'选择 PostgreSQL 16 中已加载 Apache AGE 1.6.0 的连接。整图全量到 PostgreSQL，保留顶点、边、属性和原图实体 ID。',
 ageTargetHint:'使用 PostgreSQL 的 graph_entities 表。全量完成后在一个目标事务内发布图，顶点和边的目标 ID 由 AGE 分配。',
 AGE_TARGET_GRAPH_NAME_REQUIRED:'选择一个源 Schema，并填写以小写字母开头的独立目标图名称。',
 AGE_TARGET_ENTITY_TABLE_REQUIRED:'请选择 graph_entities 表。包含 entity_id 文本主键、kind、label、start_id、end_id 和 properties JSONB。',
 AGE_TARGET_ENTITY_LIMIT:'单个图全量最多 5,000 个顶点和边。',
 AGE_16_160_REQUIRED:'请使用已安装 Apache AGE 1.6.0 的 PostgreSQL 16 数据库。'
});
Object.assign(messages.en,{
 ageTargetGraph:'Destination graph name',ageSelectedGraphs:'Selected source graphs',
 ageSourceRequirements:'Select a PostgreSQL 16 connection with Apache AGE 1.6.0. Full graph exports preserve vertices, edges, properties and original graph entity IDs.',
 ageTargetHint:'Use a PostgreSQL graph_entities table. After staging, the graph is published in one target transaction and AGE allocates destination IDs.',
 AGE_TARGET_GRAPH_NAME_REQUIRED:'Select one source schema and enter a dedicated graph name starting with a lowercase letter.',
 AGE_TARGET_ENTITY_TABLE_REQUIRED:'Select graph_entities with a text entity_id primary key, kind, label, start_id, end_id and JSONB properties.',
 AGE_TARGET_ENTITY_LIMIT:'A graph full load is limited to 5,000 vertices and edges combined.',
 AGE_16_160_REQUIRED:'Choose PostgreSQL 16 with Apache AGE 1.6.0 installed.'
});
Object.assign(messages.zh,{
 parquetEndpoint:'挂载数据集地址',parquetSelectedFiles:'源文件范围',parquetTargetPrefix:'文件名前缀',
 parquetEndpointHelp:'使用 parquet://local/目录名。目录位于执行节点的 RIVOMESH_PARQUET_ROOT 下，默认 data/parquet。无需账号或凭据。',
 parquetSourceRequirements:'从挂载目录选择不可变的文档 Parquet 文件。文件须包含 record_id 与 document 两列，document 为 JSON 对象文本。',
 parquetTargetHint:'选择有主键的 PostgreSQL 表。支持文档表和常见关系表列类型，全量完成后原子发布为 前缀__表名.parquet。',
 PARQUET_DATASET_NOT_VISIBLE:'执行节点看不到这个数据集目录。请核对挂载根和目录名称。',
 PARQUET_TARGET_PREFIX_REQUIRED:'请选择一个源 Schema，并填写小写字母开头、只包含小写字母和数字的文件名前缀。',
 PARQUET_TARGET_PRIMARY_KEY_REQUIRED:'请选择有主键的源表。',
 PARQUET_TARGET_COLUMN_TYPE_UNSUPPORTED:'此列无法导出为当前 Parquet 档案。请查看预检的列信息与支持的类型。',
 PARQUET_TARGET_TABLE_NAME_INVALID:'表名须以小写字母开头，最多 31 位，可包含数字与下划线。',
 PARQUET_TARGET_COLUMN_NAME_CONFLICT:'列名忽略大小写后重复。请调整同步范围或源表的列名。',
 PARQUET_TARGET_COLUMN_LIMIT:'当前 Parquet 档案每张表最多支持 256 列。',
 PARQUET_DOCUMENT_SCHEMA_REQUIRED:'文件须包含两列 UTF8 字符串，record_id 和 document。document 保存 JSON 对象。',
 PARQUET_WORKSPACE_INDEX_REQUIRED:'请在 FROM 指定一个已挂载的 Parquet 文件名，省略 .parquet 扩展名。',
 PARQUET_WORKSPACE_SELECT_REQUIRED:'请输入一条针对单个文件的只读 SELECT。',
 PARQUET_TARGET_FILE_EXISTS:'目标文件已存在。请选择新的文件名前缀。'
});
Object.assign(messages.en,{
 parquetEndpoint:'Mounted dataset address',parquetSelectedFiles:'Source file scope',parquetTargetPrefix:'Filename prefix',
 parquetEndpointHelp:'Use parquet://local/directory. The directory is under the executor’s RIVOMESH_PARQUET_ROOT, default data/parquet. Leave credentials blank.',
 parquetSourceRequirements:'Select immutable document Parquet files. Each file has record_id and document columns. The document column holds JSON object text.',
 parquetTargetHint:'Select PostgreSQL tables with a primary key. The full load supports document tables and common relational types, and atomically publishes prefix__table.parquet.',
 PARQUET_DATASET_NOT_VISIBLE:'The executor cannot see this dataset directory. Check the mounted root and directory name.',
 PARQUET_TARGET_PREFIX_REQUIRED:'Select one schema and an alphanumeric lowercase filename prefix starting with a letter.',
 PARQUET_TARGET_PRIMARY_KEY_REQUIRED:'Select a source table with a primary key.',
 PARQUET_TARGET_COLUMN_TYPE_UNSUPPORTED:'The column cannot be exported by this Parquet profile. Check the column in preflight and review the supported types.',
 PARQUET_TARGET_TABLE_NAME_INVALID:'Use a table name up to 31 characters, starting with a lowercase letter and allowing digits and underscores.',
 PARQUET_TARGET_COLUMN_NAME_CONFLICT:'Column names collide when compared without case. Adjust the source columns or sync scope.',
 PARQUET_TARGET_COLUMN_LIMIT:'This Parquet profile supports up to 256 columns per table.',
 PARQUET_DOCUMENT_SCHEMA_REQUIRED:'Use two UTF8 columns, record_id and document. The document column holds JSON object text.',
 PARQUET_WORKSPACE_INDEX_REQUIRED:'Use one mounted filename without the .parquet extension in FROM.',
 PARQUET_WORKSPACE_SELECT_REQUIRED:'Enter one read-only SELECT against a single file.',
 PARQUET_TARGET_FILE_EXISTS:'The target file already exists. Choose a separate filename prefix.'
});
function renderAdapters(){
 window.RivomeshConnectionReadiness?.render();
 const query=$('adapter-search').value.trim().toLowerCase();
 const statusFilter=$('adapter-status-filter').value,roleFilter=$('adapter-role-filter').value;
 const inputs=[capabilities,window.RivomeshConnections,lang,adapterCategory,query,statusFilter,roleFilter];
 if(inputs.every((value,index)=>value===renderedAdapterView[index]))return;
 renderedAdapterView=inputs;
 const root=$('adapter-list'),fragment=document.createDocumentFragment();
 const products=new Map();
 for(const adapter of capabilities){
  const id=window.RivomeshConnections?.rabbitProtocol(adapter.id)?'RABBITMQ':adapter.id;
  if(!products.has(id))products.set(id,[]);
  products.get(id).push(adapter);
 }
 const plans=new Map((window.RivomeshAdapterRoadmap||[]).map(candidate=>[candidate.id,candidate]));
 for(const [id,candidate] of plans){
  if(products.has(id))continue;
  products.set(id,['SOURCE','SINK'].map((role,index)=>({
   role,status:'PLANNED',note:candidate.en[index],noteZh:candidate.zh[index]
  })));
 }
 const assessments=new Map();
 for(const candidate of window.RivomeshAdapterAssessments||[]){
  if(products.has(candidate.id))continue;
  assessments.set(candidate.id,candidate);
  products.set(candidate.id,[{status:'ASSESSMENT'}]);
 }
 const visibleProducts=[];
 const terms=query.split(/\s+/).filter(Boolean);
 for(const [id,roles] of products){
  const candidate=plans.get(id)||assessments.get(id),category=roles.find(role=>role.category)?.category||candidate?.category||adapterCategoryOf(id);
  if(adapterCategory!=='ALL'&&adapterCategory!==category)continue;
  const matches=roles.filter(adapter=>(statusFilter==='ALL'||adapter.status===statusFilter)
    &&(roleFilter==='ALL'||adapter.role===roleFilter));
  if(!matches.length)continue;
  const productLabel=window.RivomeshConnections?.productLabel(id);
  const name=(lang==='zh'?candidate?.nameZh:null)||candidate?.name||roles.find(role=>role.name)?.name||productLabel||id;
  const searchText=[name,id,candidate?.name,candidate?.nameZh,productLabel,t('adapterCategory_'+category),
   candidate?.description,candidate?.descriptionZh,...roles.flatMap(adapter=>[adapter.note,adapter.noteZh])]
   .filter(Boolean).join(' ').toLowerCase();
  if(!terms.every(term=>searchText.includes(term)))continue;
  const status=adapterStatusOrder.find(value=>matches.some(adapter=>adapter.status===value));
  const assessment=assessments.get(id);
  visibleProducts.push({id,name,category,status,roles,candidate,assessment});
 }
 const byName=new Intl.Collator(lang==='zh'?'zh-CN':'en',{numeric:true,sensitivity:'base'});
 visibleProducts.sort((a,b)=>adapterStatusOrder.indexOf(a.status)-adapterStatusOrder.indexOf(b.status)
  ||byName.compare(a.name,b.name)||byName.compare(a.id,b.id));
 $('adapter-roadmap-guide').href='/operations/'+(lang==='zh'?'zh-CN':'en')+'/connector-roadmap.md';
 $('adapter-redis-trademark').classList.toggle('hidden',!visibleProducts.some(({id})=>id==='REDIS'||id==='REDIS_STREAMS'));
 for(const {id,name,category,status,roles,candidate,assessment} of visibleProducts){
  const box=text('article','',roles.every(role=>role.status==='PLANNED')?'planned':'');
  box.dataset.adapterProduct=id;box.dataset.adapterCategory=category;box.dataset.adapterStatus=status;
  if(plans.has(id))box.dataset.adapterRoadmap='';
  const logo=roles.find(role=>role.logo)?.logo;
  const mark=logo?window.RivomeshConnections?.brandMark(id,logo):candidate?roadmapMark(candidate,name):window.RivomeshConnections?.brandMark(id);
  const heading=text('div','','adapter-card-heading'),identity=text('div','');
  identity.append(text('strong',name),text('span',t('adapterCategory_'+category),'adapter-category-label'));
  if(mark)heading.append(mark);
  heading.append(identity);
  if(assessment){
   heading.append(text('span',t('ASSESSMENT'),'badge adapter-assessment-status'));
   box.append(heading,text('p',lang==='zh'?assessment.descriptionZh:assessment.description,'adapter-assessment-description'));
   fragment.append(box);
   continue;
  }
  if(id==='RABBITMQ'&&['RABBITMQ:SINK','RABBITMQ_QUEUE:SOURCE','RABBITMQ_STREAM:SOURCE','RABBITMQ_STREAM:SINK']
      .every(profile=>roles.some(role=>role.id+':'+role.role===profile&&role.status==='VERIFIED')))
   heading.append(badge('VERIFIED'));
  box.append(heading);
  const protocols=new Map();
  for(const adapter of roles){
   const protocol=window.RivomeshConnections?.rabbitProtocol(adapter.id);
   let profile=box;
   if(protocol){
    if(!protocols.has(protocol)){
     const group=text('div','','adapter-protocol');
     group.append(text('h3',window.RivomeshConnections.rabbitProtocolLabel(protocol)));
     box.append(group);protocols.set(protocol,group);
    }
    profile=protocols.get(protocol);
   }
   const section=text('section','','adapter-role');
   const note=(lang==='zh'?adapter.noteZh:null)||adapter.note;
   section.append(badge(adapter.status),text('p',t(adapter.role)+(note?' · '+note:'')));
   if(adapter.verificationScope)section.append(text('p',t('adapterVerification_'+
    (adapter.verificationScope==='LOCAL_MULTI_CONTAINER'&&['STARROCKS','GREENPLUM','CLOUDBERRY','MONGODB','REDIS'].includes(id)
     ?'LOCAL_DATABASES':adapter.verificationScope)),'subtle'));
   if(adapter.role==='SINK'){
    const recovery=[['transactionSkip','adapterRecoverySkip'],['transactionCompensation','adapterRecoveryCompensation'],['rebuildMode','adapterRecoveryRebuild'],
     ['failureReceiptReview','adapterRecoveryReceipt'],['gapNotification','adapterRecoveryNotice']]
     .filter(([field])=>adapter[field]!=null)
     .map(([field,label])=>t(label)+' · '+t('adapterRecovery_'+adapter[field]));
    if(recovery.length)section.append(text('p',recovery.join(' / '),'subtle'));
   }
   profile.append(section);
  }
  const operational=roles.find(role=>role.connectionSetup);
  if(operational){
   const list=text('dl','','adapter-operational');
   for(const [field,key] of [['connectionSetup','adapterConnectionSetup'],['sqlWorkspace','adapterSqlWorkspace'],
    ['taskJournal','adapterTaskJournal'],['journalConnection','adapterJournalConnection'],['externalJournal','adapterExternalJournal']]){
    const status=operational[field];
    if(!status)continue;
    const row=text('div'),value=text('dd');
    value.append(badge(status==='UNSUPPORTED'?'adapterUnsupported':status));
    row.append(text('dt',t(field==='sqlWorkspace'&&['REDIS','MONGODB','HBASE','QDRANT'].includes(id)?'dataWorkspaceButton':key)),value);
    list.append(row);
   }
   box.append(list);
   if(operational.externalJournal==='UNSUPPORTED')
    box.append(text('p',t(operational.taskJournal==='VERIFIED'?'adapterExternalJournalVerified':'adapterExternalJournalUnavailable'),'subtle'));
  }
  fragment.append(box);
 }
 $('adapter-count').textContent=t('adapterCount')+' · '+visibleProducts.length;
 if(!visibleProducts.length)fragment.append(text('p',t('adapterNoMatch'),'subtle'));
 root.replaceChildren(fragment);
}
Object.assign(messages.zh,{db2Database:'Db2 数据库',db2SourceRequirements:'Db2 LUW 源端使用全量快照。选择具有源表读取权限的账号。'});
Object.assign(messages.en,{db2Database:'Db2 database',db2SourceRequirements:'Db2 LUW sources use a full snapshot. Select an account with read access to the source tables.'});
const validOracleStartCut=value=>/^[A-Za-z0-9_-]{1,1800}\.[a-f0-9]{64}$/.test(value);
Object.assign(messages.zh,{
 oracleHistoricalStart:'指定 Oracle 起点',
 oraclePreparedCut:'已准备的 SCN 起点',
 oracleRequestedScn:'同一保留窗口内的后续 SCN（可选）',
 oracleHistoricalHint:'从同一源库和同一组表的一次连接检查中取得。只用于仅增量消息目标。留空则从当前位点开始。',
 oracleCutReady:'复制下方起点，供新任务从此 SCN 重放。源库需保留本次检查覆盖的归档。',
 ORACLE_HISTORICAL_CUT_INVALID:'请粘贴从连接检查结果复制的完整 Oracle 起点。',
 ORACLE_HISTORICAL_START_UNSUPPORTED_PROFILE:'Oracle 历史起点只用于在线字典和仅增量消息目标。',
 ORACLE_HISTORICAL_START_NOT_ARCHIVED:'归档还未覆盖指定 SCN。归档日志完成切换后重新检查。',
 ORACLE_HISTORICAL_SCHEMA_CHANGED:'表范围或表结构与起点对不上。请检查源表并重新准备起点。',
 ORACLE_HISTORICAL_START_BEFORE_CUT:'所选 SCN 不能早于已准备的起点。',
 ORACLE_HISTORICAL_START_AHEAD:'指定 SCN 超过了当前主库的位点。',
 ORACLE_HISTORICAL_PRIMARY_KEY_REQUIRED:'为每张选定的 Oracle 源表提供主键后再准备历史起点。'
});
Object.assign(messages.en,{
 oracleHistoricalStart:'Specify an Oracle start position',
 oraclePreparedCut:'Prepared SCN start position',
 oracleRequestedScn:'Later SCN in the same retained window (optional)',
 oracleHistoricalHint:'Copy the result of a connection check for the same Oracle source and tables. Use changes-only messaging destinations. Leave blank to start at the current position.',
 oracleCutReady:'Copy this start position to replay from this SCN in a new task. Keep the archive logs that cover the check.',
 ORACLE_HISTORICAL_CUT_INVALID:'Paste the complete Oracle start position from the connection check.',
 ORACLE_HISTORICAL_START_UNSUPPORTED_PROFILE:'An Oracle historical start requires an online dictionary and changes-only messaging destinations.',
 ORACLE_HISTORICAL_START_NOT_ARCHIVED:'Archived redo does not yet reach the requested SCN. Complete a log switch and check again.',
 ORACLE_HISTORICAL_SCHEMA_CHANGED:'The table scope or schema differs from the prepared position. Review the source tables and prepare a new position.',
 ORACLE_HISTORICAL_START_BEFORE_CUT:'The requested SCN precedes the prepared start.',
 ORACLE_HISTORICAL_START_AHEAD:'The requested SCN is ahead of the current primary.',
 ORACLE_HISTORICAL_PRIMARY_KEY_REQUIRED:'Every selected Oracle source table needs a primary key for a historical start.'
});
function renderOracleStartCut(root,task){
 const cut=[...(task.operations||[])].reverse().find(op=>op.action==='CHECK'&&op.status==='SUCCEEDED'&&op.result?.oracleStartCut)?.result?.oracleStartCut;
 if(!cut||typeof cut.preparedCut!=='string'||!validOracleStartCut(cut.preparedCut)||!/^\d{1,20}$/.test(cut.scn))return;
 const section=text('details','','callout'),label=text('label'),input=document.createElement('textarea');
 input.readOnly=true;input.rows=3;input.spellcheck=false;input.value=cut.preparedCut;
 label.append(text('span',t('oraclePreparedCut')),input);
 section.append(text('summary',t('oraclePreparedCut')+' · SCN '+cut.scn),text('p',t('oracleCutReady')),label);
 root.append(section);
}

function openCreate(){if(!can('TASK_CREATE'))return;step=0;$('create-form').reset();delete $('create-form').elements.targetSchema.dataset.database;$('create-owner').value=$('task-owner').value;$('create-auto-placement').checked=$('task-auto-placement').checked;renderOwners();$('extra-targets').replaceChildren();$('first-extra-mappings').replaceChildren();$('primary-messaging').replaceChildren();extraTargetCounter=1;delete $('create-form').elements.targetType.dataset.configuredProduct;$('primary-target-change').hidden=true;$('wizard-runtime-settings').open=false;$('gauss-cn-guide').open=false;$('gauss-lsn-guide').open=false;$('gauss-cn-guide').querySelector('.gauss-cn-create-help').open=false;$('wizard-plan-json').open=false;$('step-1').querySelector('.wizard-target-index-policy').open=false;window.RivomeshConnections?.beginWizard();clearWizardErrors();const id=crypto.getRandomValues(new Uint32Array(1))[0]||910001;$('create-form').elements.serverId.value=id;wizardMode();showStep();showManagedDialog($('create-dialog'));}
function mysqlGroupMembers(value){
 const entries=value.trim().split(/[\n,]+/).map(entry=>entry.trim()).filter(Boolean);
 const members=entries.map(entry=>{
  const match=/^(\[[a-f0-9:.]+\]|[a-z0-9][a-z0-9._-]*):([0-9]{1,5})$/i.exec(entry);
  const port=Number(match?.[2]);
  return match&&port>=1&&port<=65535?{host:match[1].toLowerCase(),port}:null;
 });
 if(members.length<2||members.some(member=>member===null)
   ||new Set(members.map(member=>member.host+':'+member.port)).size!==members.length)return null;
 return members;
}
function kafkaBootstrap(value){
 return value.split(',').map(address=>address.trim().replace(/^kafka:\/\//,''));
}
function kafkaSourceCredentials(f){
 const active=wizardSource()==='KAFKA',sasl=active&&f.kafkaSourceSecurity.value.startsWith('SASL_');
 for(const field of [f.kafkaSourceMechanism,f.kafkaSourceCa]){
  const enabled=field===f.kafkaSourceCa?active&&f.kafkaSourceSecurity.value.endsWith('SSL'):sasl;
  field.disabled=!enabled;
  field.closest('label').classList.toggle('hidden',!enabled);
 }
}
function sourceConfiguration(f){
 const type=wizardSource(),source={clusterId:f.clusterId.value.trim()};
 const version=window.RivomeshConnections?.wizardSourceVersion().expected;
 if(providedFile(type)){
  Object.assign(source,{type,topology:'SINGLE',jdbc:{},connectorKind:'FILE_SNAPSHOT'});
 }else if(type==='IBM_DB2'){
  Object.assign(source,{type,database:f.pgDatabase.value.trim(),topology:'SINGLE',db2:{}});
 }else if(['KINGBASE','DM','GBASE_8C','GBASE_8S','GREENPLUM','CLOUDBERRY','SAP_HANA'].includes(type)){
  Object.assign(source,{type,database:f.pgDatabase.value.trim(),topology:'SINGLE',jdbc:{}});
 }else if(type==='REDIS'||catalogSnapshotProduct(type)){
  Object.assign(source,{type,topology:'SINGLE',jdbc:{}});
  if(type==='PERCONA_SERVER')source.serverId=Number(f.serverId.value);
 }else if(type==='GAUSSDB'){
  Object.assign(source,{type,database:f.pgDatabase.value.trim(),topology:'SINGLE',postgresql:{}});
  const mode=wizardGaussMode();
  if(mode!=='SNAPSHOT'){
   source.expectedVersion='505.2.1.SPC0800';
   const cn=mode.startsWith('CN_'),position=f.gaussStartLsn.value.trim();
   source.gaussdbCdc={profile:cn?'DISTRIBUTED_CN_CSN_EXPERIMENTAL'
    :mode==='DISTRIBUTED'?'DISTRIBUTED_DN_SQL_LSN_EXPERIMENTAL':'CENTRALIZED_B_SQL_LSN_EXPERIMENTAL',
    slot:f.gaussStartSlot.value.trim(),[cn?'startCsn':'startLsn']:position};
   if(cn&&f.gaussReplicationPort.value)source.gaussdbCdc.replicationPort=Number(f.gaussReplicationPort.value);
   if(mode==='DISTRIBUTED')source.gaussdbCdc.nodeName=window.RivomeshConnections?.wizardGaussSource()?.nodeName;
  }
 }else if(['POSTGRESQL','OPENGAUSS'].includes(type)){
  Object.assign(source,{type,database:f.pgDatabase.value.trim(),topology:'SINGLE',
   postgresql:{publication:f.pgPublication.value.trim(),slotPrefix:f.pgSlotPrefix.value.trim(),failoverSlot:!f.pgFailoverSlot.disabled&&f.pgFailoverSlot.checked}});
  if(!f.pgSecondaryIndexes.disabled&&f.pgSecondaryIndexes.checked)source.postgresql.captureSecondaryIndexes=true;
  if(!f.pgStartLsn.disabled&&f.pgStartLsn.value.trim())Object.assign(source.postgresql,{
   startLsn:f.pgStartLsn.value.trim(),startSlot:f.pgStartSlot.value.trim(),
   startSystemId:f.pgStartSystemId.value.trim(),startTimeline:f.pgStartTimeline.value.trim()
  });
 }else if(type==='ORACLE'){
  Object.assign(source,{type,database:f.oraclePdb.value.trim(),topology:'SINGLE',oracle:{
   tables:oracleTables()}});
  if(f.oracleVirtualNumeric.checked)source.oracle.allowVirtualNumericColumns=true;
  if(f.oracleStartCut.value.trim())source.oracle.startCut=f.oracleStartCut.value.trim();
  if(f.oracleStartScn.value.trim())source.oracle.startScn=f.oracleStartScn.value.trim();
 }else if(type==='SQLSERVER'){
  Object.assign(source,{type,database:f.sqlServerDatabase.value.trim(),topology:'SINGLE',
   sqlserver:{tables:sqlServerTables(),fenceTable:f.sqlServerFence.value.trim()}});
  const startLsn=f.sqlServerStartLsn.value.trim();
  if(startLsn)Object.assign(source.sqlserver,{startLsn,startDatabaseGuid:f.sqlServerStartDatabaseGuid.value.trim()});
 }else if(type==='KAFKA'){
  Object.assign(source,{type,kafka:{topic:f.kafkaSourceTopic.value.trim(),groupId:f.kafkaSourceGroup.value.trim(),start:f.kafkaSourceStart.value}});
 }else if(type==='REDIS_STREAMS'){
  Object.assign(source,{type,redisStreams:{stream:f.redisSourceStream.value.trim(),groupId:f.redisSourceGroup.value.trim(),start:f.redisSourceStart.value}});
 }else if(type==='PULSAR'){
  Object.assign(source,{type,pulsar:{topic:f.pulsarSourceTopic.value.trim(),subscription:f.pulsarSourceSubscription.value.trim()}});
 }else if(type==='NATS_JETSTREAM'){
  Object.assign(source,{type,natsJetStream:{stream:f.natsSourceStream.value.trim(),durable:f.natsSourceDurable.value.trim(),start:f.natsSourceStart.value}});
 }else if(type==='IBM_MQ'){
  Object.assign(source,{type,ibmMq:{queue:f.ibmMqSourceQueue.value.trim(),
   maxMessageBytes:Number(f.ibmMqSourceMaxKiB.value)*1024}});
 }else if(type==='EMQX'){
  Object.assign(source,{type,emqx:{topic:f.emqxSourceTopic.value.trim(),
   sessionExpirySeconds:Number(f.emqxSourceSessionExpiry.value),maxMessageBytes:Number(f.emqxSourceMaxKiB.value)*1024}});
 }else if(type==='RABBITMQ_QUEUE'){
  Object.assign(source,{type,rabbitQueue:{queue:f.rabbitQueueSourceQueue.value.trim()}});
 }else if(type==='RABBITMQ_STREAM'){
  const limit=f.rabbitStreamSourceMaxKiB.value, partitions=f.rabbitStreamSourcePartitions.value;
  Object.assign(source,{type,rabbitStream:{stream:f.rabbitStreamSourceStream.value.trim(),
   consumer:f.rabbitStreamSourceConsumer.value.trim(),...(partitions?{superStreamPartitions:Number(partitions)}:{}),...(limit?{maxMessageBytes:Number(limit)*1024}:{})}});
 }else if(type==='ROCKETMQ'){
  Object.assign(source,{type,rocketmq:{topic:f.rocketSourceTopic.value.trim(),groupId:f.rocketSourceGroup.value.trim(),start:f.rocketSourceStart.value}});
 }else if(type==='ACTIVEMQ_ARTEMIS'||type==='ACTIVEMQ_CLASSIC'){
  const profile=messageSourceCatalog[type][0],queue=f[profile+'SourceQueue'].value.trim();
  const limit=f[profile+'SourceMaxKiB'].value;
  Object.assign(source,{type,[profile]:{queue,...(limit?{maxMessageBytes:Number(limit)*1024}:{})}});
 }else{
  Object.assign(source,{type,serverId:Number(f.serverId.value)});
 }
 if(version&&!source.expectedVersion)source.expectedVersion=version;
 return source;
}
Object.assign(messages.zh,{
 messageQueue:'队列名称',rabbitSourceConsumer:'任务专用消费者名称',
 brokerSourceLimit:'每条消息大小上限（KiB）',
 artemisSourceRequirements:'选择已保存的 Artemis 连接与持久独占队列。仅消费字节消息，写入同步日志后提交接收确认。',
 classicSourceRequirements:'选择已保存的 Classic 连接与专用持久队列。仅消费字节消息，写入同步日志后提交接收确认。',
 ibmMqSourceRequirements:'选择已保存的 IBM MQ 连接和专用持久本地队列。联系队列管理员登记队列身份。目标选择 PostgreSQL。',
 ibmMqTargetHelp:'选择已建的专用 IBM MQ 本地队列。投递成功以 Broker 持久提交为准。消费应用按事件 ID 去重。',
 IBM_MQ_SDK_UNAVAILABLE:'请让部署管理员将 IBM MQ Java 客户端和依赖加入当前执行节点的 classpath 后重启。',
 IBM_MQ_QUEUE_IDENTITY_REQUIRED:'请联系 IBM MQ 管理员在专用队列描述设置唯一的 rivomesh:UUID 标识，再试一次。',
 IBM_MQ_QUEUE_PERMISSION_REQUIRED:'请让 IBM MQ 管理员检查队列管理器的查询权限和该队列的 GET 或 PUT、INQ 权限。',
 IBM_MQ_SOURCE_QUEUE_CHANGED:'当前队列身份与原位点不一致。请联系 IBM MQ 管理员恢复原队列和数据卷，核对缺口后再继续。',
 IBM_MQ_TARGET_QUEUE_CHANGED:'当前目标队列身份已改变。请恢复原队列，并核对尚未投递的消息。',
 emqxSourceSessionExpiry:'离线会话保留时间（秒）',
 emqxSourceRequirements:'选择已保存的 EMQX 连接和一个明确的主题。启用 Broker 持久会话，发布者使用 MQTT 5 QoS 1 和唯一事件 ID。目标选择 PostgreSQL。',
 EMQX_SOURCE_SESSION_LOST:'原持久会话已丢失。请联系 EMQX 管理员恢复原会话存储，核对离线缺口后再恢复采集。',
 EMQX_SOURCE_EVENT_ID_REQUIRED:'请让发布应用为每条消息设置一个唯一的 MQTT 5 用户属性 rivomesh-event-id。重投时沿用原 ID。',
 EMQX_SOURCE_SUBSCRIPTION_REJECTED:'请让 EMQX 管理员检查当前账号对该主题的 QoS 1 订阅权限。',
 EMQX_SOURCE_SUBSCRIPTION_CHANGED:'请让 EMQX 管理员核对原有主题订阅及 MQTT 5 订阅标识。',
 EMQX_SOURCE_DURABLE_QOS1_REQUIRED:'请让发布应用使用 QoS 1，关闭保留标记和消息过期时间。',
 EMQX_SOURCE_MESSAGE_TOO_LARGE:'请核对发布消息大小和任务中设置的消息大小上限。',
 rabbitQueueSourceRequirements:'选择保存的 RabbitMQ 连接和专用 Quorum 队列。发布者必须为每条持久消息设置唯一消息 ID。',
 rabbitSuperStreamPartitions:'Super Stream 分区数（可选）',rabbitSuperStreamHint:'留空时使用单个 Stream。使用 Super Stream 时填写已创建的 2 到 8 个分区。',
 rabbitStreamSourceRequirements:'选择保存的 RabbitMQ Stream 连接和专用消费者。首次从最早保留的位点开始，重启后沿用原位点。',
 rocketSourceRequirements:'选择保存的 RocketMQ 连接、单队列主题和任务专用消费组。重启后沿用已保存位点。使用 ACL 2.0 时，在连接的源端账号中保存 AccessKey 和 SecretKey。',
 ROCKETMQ_SOURCE_CREDENTIAL_PAIR_REQUIRED:'启用 RocketMQ ACL 时，源端账号和凭据必须同时填写。',
 ROCKETMQ_SOURCE_ACCESS_REJECTED:'RocketMQ Broker 拒绝了源端请求。请让 Broker 管理员检查 AccessKey、SecretKey 和 Broker 配置、主题及消费组权限。',
 ROCKETMQ_SOURCE_ACL2_REQUIRED:'已配置源端凭据。请让 RocketMQ 管理员检查 Broker 是否已启用 ACL 2.0 认证和授权。',
 natsSourceEndpoints:'其他 NATS 地址（逗号分隔，可选）',natsSourceDurable:'任务专用持久消费者前缀',
 natsSourceCredential:'密码或令牌',natsSourceRequirements:'使用已创建、文件持久化的 JetStream。用户名留空时使用令牌。消息在写入同步日志后确认，可写入 PostgreSQL 或转发为 Kafka 的 RivoMesh 事件。',
 pulsarSourceSubscription:'任务专用订阅前缀',
 pulsarSourceRequirements:'使用预先创建的持久非分区 Topic，从最早保留的消息开始。RivoMesh 通过独占订阅采集，写入同步日志后逐条确认，并追加写入 PostgreSQL。',
 pulsarSourceEndpointInvalid:'请填写 Pulsar 二进制地址和匹配的管理地址。',
 redisSourceGroup:'任务专用消费组前缀',
 redisSourceRequirements:'使用已创建的持久 Redis Stream，目标选择 PostgreSQL。RivoMesh 在同步日志成功写入后确认消息，任务重启后继续处理待确认记录。',
 redisKeySourceRequirements:'按连接地址中的数据库编号读取全部字符串键，写入 PostgreSQL 的 redis_strings 表。保留键值字节和过期时间。支持 Redis 7.4 单实例、最多 10,000 个键，单值上限 256 KiB，键值合计上限 4 MiB。',
 redisSourceEndpointInvalid:'请输入 Redis 连接地址，例如 redis://redis:6379/0 或 rediss://redis:6379/0。',
 kafkaSourceBootstrap:'Broker 地址（主机:端口，多个用逗号分隔）',kafkaSourceGroup:'此任务专用的消费组',
 kafkaSourceStart:'首次读取位置',kafkaStartEarliest:'最早保留的消息',kafkaStartLatest:'从此刻的新消息开始',
 kafkaSourceCa:'执行节点上的 CA 文件绝对路径（可选）',
 kafkaSourceRequirements:'使用已创建的 Kafka Topic 和专用消费组。可以保留原始消息转发到 Kafka，或追加到 PostgreSQL。重启后从保存的分区位点继续。',
 kafkaSourceBootstrapInvalid:'请填写 1–20 个不同的 Broker 地址，例如 kafka:9092。',
 businessStructurePolicy:'目标业务表结构',structurePolicy_CREATE_IF_MISSING:'缺失时创建',
 structurePolicy_USE_EXISTING:'使用已有结构',
 TARGET_EXISTING_STRUCTURE_REQUIRED:'请在目标端创建兼容的业务表，然后从原位点恢复。',
 TARGET_EXISTING_STRUCTURE_PROFILE_UNSUPPORTED:'当前仅支持 PostgreSQL 和 MySQL 的非分片表使用已有结构。'
});
Object.assign(messages.en,{
 messageQueue:'Queue name',rabbitSourceConsumer:'Dedicated consumer name',
 brokerSourceLimit:'Maximum message size (KiB)',
 artemisSourceRequirements:'Choose a saved Artemis connection and a durable exclusive queue. Rivomesh consumes binary messages and commits acknowledgements after journaling.',
 classicSourceRequirements:'Choose a saved Classic connection and a dedicated durable queue. Rivomesh consumes binary messages and commits acknowledgements after journaling.',
 ibmMqSourceRequirements:'Choose a saved IBM MQ connection and a dedicated persistent local queue. Ask the queue administrator to assign its identity. Select PostgreSQL as the target.',
 ibmMqTargetHelp:'Choose a pre-created dedicated IBM MQ local queue. A successful persistent broker commit confirms delivery. Consumers deduplicate using the event ID.',
 IBM_MQ_SDK_UNAVAILABLE:'Ask the deployment administrator to add the IBM MQ Java client and dependencies to the executor classpath and restart it.',
 IBM_MQ_QUEUE_IDENTITY_REQUIRED:'Ask the IBM MQ administrator to set a unique rivomesh:UUID description on the dedicated queue.',
 IBM_MQ_QUEUE_PERMISSION_REQUIRED:'Ask the IBM MQ administrator to check queue manager inquiry and the queue’s GET or PUT and INQ permissions.',
 IBM_MQ_SOURCE_QUEUE_CHANGED:'The queue identity differs from the checkpoint. Ask the IBM MQ administrator to restore the original queue and volume and check for gaps.',
 IBM_MQ_TARGET_QUEUE_CHANGED:'The destination queue identity changed. Restore the original queue and check pending publications.',
 emqxSourceSessionExpiry:'Offline session expiry (seconds)',
 emqxSourceRequirements:'Choose a saved EMQX connection and one exact topic. Enable durable sessions on the broker, publish with MQTT 5 QoS 1 and a unique event ID, and select PostgreSQL as the target.',
 EMQX_SOURCE_SESSION_LOST:'The durable session is missing. Ask your EMQX administrator to restore the original session store and check for gaps before resuming.',
 EMQX_SOURCE_EVENT_ID_REQUIRED:'Set one unique rivomesh-event-id MQTT 5 user property on each message. Reuse its value on retries.',
 EMQX_SOURCE_SUBSCRIPTION_REJECTED:'Ask your EMQX administrator to check the account’s permission to subscribe to the topic at QoS 1.',
 EMQX_SOURCE_SUBSCRIPTION_CHANGED:'Ask your EMQX administrator to check the original topic subscription and MQTT 5 subscription identifier.',
 EMQX_SOURCE_DURABLE_QOS1_REQUIRED:'Ask the publisher to use QoS 1 and disable the retain flag and message expiry.',
 EMQX_SOURCE_MESSAGE_TOO_LARGE:'Check the published message size and the task’s message size limit.',
 rabbitQueueSourceRequirements:'Choose a saved RabbitMQ connection and a dedicated quorum queue. The publisher must assign every persistent message a unique ID.',
 rabbitSuperStreamPartitions:'Super Stream partitions (optional)',rabbitSuperStreamHint:'Leave blank for a single stream. For a Super Stream, enter its existing partition count from 2 to 8.',
 rabbitStreamSourceRequirements:'Choose a saved RabbitMQ Stream connection and a dedicated consumer. The first run starts at the earliest retained offset. Restarts use the saved position.',
 rocketSourceRequirements:'Choose a saved RocketMQ connection, a single-queue topic and a dedicated consumer group. Restarts use the saved position. For ACL 2.0, save the AccessKey and SecretKey in the connection’s source role.',
 ROCKETMQ_SOURCE_CREDENTIAL_PAIR_REQUIRED:'Enter both source credentials to use RocketMQ ACL.',
 ROCKETMQ_SOURCE_ACCESS_REJECTED:'The RocketMQ broker rejected a source request. Ask the broker administrator to check the AccessKey, SecretKey, and permissions for broker configuration, the topic and consumer group.',
 ROCKETMQ_SOURCE_ACL2_REQUIRED:'Source credentials are configured. Ask the RocketMQ administrator to verify that ACL 2.0 authentication and authorization are enabled on the broker.',
 natsSourceEndpoints:'Additional NATS endpoints (optional, comma-separated)',natsSourceDurable:'Durable consumer prefix for this task',
 natsSourceCredential:'Password or token',natsSourceRequirements:'Use a pre-created file-backed JetStream. A blank username selects token authentication. Records are acknowledged after journaling. Choose PostgreSQL for database rows or Kafka for RivoMesh events.',
 pulsarSourceSubscription:'Subscription prefix for this task',
 pulsarSourceRequirements:'Use a pre-created persistent, non-partitioned topic. An exclusive subscription starts at the earliest retained message, acknowledges each record after journaling and appends to PostgreSQL.',
 pulsarSourceEndpointInvalid:'Enter a Pulsar binary endpoint and a matching admin endpoint.',
 redisSourceGroup:'Consumer group prefix for this task',
 redisSourceRequirements:'Use an existing persistent Redis stream and a PostgreSQL destination. RivoMesh acknowledges messages after journaling and resumes pending entries after restart.',
 redisKeySourceRequirements:'Read all string keys in the logical database from the connection and save them in PostgreSQL as redis_strings. Key and value bytes and expiry are preserved. Redis 7.4 standalone, up to 10,000 keys, 256 KiB per value and 4 MiB total.',
 redisSourceEndpointInvalid:'Enter a Redis endpoint such as redis://redis:6379/0 or rediss://redis:6379/0.',
 kafkaSourceBootstrap:'Broker addresses (host:port, comma-separated)',kafkaSourceGroup:'Consumer group dedicated to this task',
 kafkaSourceStart:'Initial position',kafkaStartEarliest:'Earliest retained message',kafkaStartLatest:'New messages only',
 kafkaSourceCa:'Absolute CA file path on the worker (optional)',
 kafkaSourceRequirements:'Use a pre-created Kafka topic and a dedicated consumer group. Forward raw records to Kafka or append them to PostgreSQL. Restart resumes from saved partition positions.',
 kafkaSourceBootstrapInvalid:'Enter 1–20 distinct broker addresses, for example kafka:9092.',
 businessStructurePolicy:'Destination business table structure',structurePolicy_CREATE_IF_MISSING:'Create if missing',
 structurePolicy_USE_EXISTING:'Use existing structure',
 TARGET_EXISTING_STRUCTURE_REQUIRED:'Create a compatible business table on the destination, then resume from the saved checkpoint.',
 TARGET_EXISTING_STRUCTURE_PROFILE_UNSUPPORTED:'Existing structure is supported for non-sharded PostgreSQL and MySQL tables.'
});
const pipelineRuntimeDefaults={chunkSize:1000,pollIntervalMillis:200,retryDelayMillis:2000};
function wizardRuntimeSettings(fields){
 return Object.fromEntries(Object.entries(pipelineRuntimeDefaults)
  .map(([key])=>[key,fields[key].valueAsNumber])
  .filter(([key,value])=>Number.isInteger(value)&&value!==pipelineRuntimeDefaults[key]));
}
function configFromForm(){const f=$('create-form').elements,source=sourceConfiguration(f);
 const target={type:f.targetType.value,schema:f.targetSchema.value.trim(),metadataSchema:f.metadataSchema.value.trim()};
 const dbs=sourceDatabases(),mappings={};if(dbs.length)mappings[dbs[0]]=target.schema;$('first-extra-mappings').querySelectorAll('input').forEach(input=>mappings[input.dataset.database]=input.value.trim());
 const targets=[{id:f.targetId.value.trim(),product:target.type,metadataSchema:target.metadataSchema,mappings,uniquePolicy:f.uniquePolicy.value}];
 if(f.syncMode.value!=='SNAPSHOT_AND_INCREMENTAL')targets[0].syncMode=f.syncMode.value;
 if(!f.businessStructurePolicy.disabled&&f.businessStructurePolicy.value==='USE_EXISTING')targets[0].businessStructurePolicy='USE_EXISTING';
 Object.assign(targets[0],tableRoutesFromForm($('primary-table-routes'),mappings));
 document.querySelectorAll('#extra-targets .target-settings').forEach(card=>{const value=field=>card.querySelector('[data-field="'+field+'"]').value,rows={};card.querySelectorAll('.mapping-fields input').forEach(input=>rows[input.dataset.database]=input.value.trim());targets.push({id:value('id').trim(),product:value('product'),metadataSchema:value('metadataSchema').trim(),mappings:rows,uniquePolicy:value('uniquePolicy')});if(value('syncMode')!=='SNAPSHOT_AND_INCREMENTAL')targets.at(-1).syncMode=value('syncMode');if(value('businessStructurePolicy')==='USE_EXISTING')targets.at(-1).businessStructurePolicy='USE_EXISTING';Object.assign(targets.at(-1),tableRoutesFromForm(card.querySelector('.table-routes'),rows));});
 targets.forEach((target,index)=>{if(target.product==='GBASE_8S')target.metadataSchema=Object.values(target.mappings)[0];if(target.product==='DM'){const root=index===0?$('primary-messaging'):document.querySelectorAll('#extra-targets .messaging-settings')[index-1];target.dm={acknowledgeTextConversions:root.querySelector('[data-field=dmAcknowledgement]').checked};}if(target.product==='HIVE'){const root=index===0?$('primary-messaging'):document.querySelectorAll('#extra-targets .messaging-settings')[index-1];target.hive=hiveSettingsFromForm(root,target.syncMode==='INCREMENTAL_ONLY');}if(target.product==='CLICKHOUSE')target.clickhouse=clickHouseSettingsFromForm(index===0?$('primary-messaging'):document.querySelectorAll('#extra-targets .messaging-settings')[index-1]);if(target.product==='DORIS')target.doris=dorisSettingsFromForm(index===0?$('primary-messaging'):document.querySelectorAll('#extra-targets .messaging-settings')[index-1],target.syncMode==='INCREMENTAL_ONLY');if(target.product==='GBASE_8A'&&target.syncMode==='INCREMENTAL_ONLY'){const root=index===0?$('primary-messaging'):document.querySelectorAll('#extra-targets .messaging-settings')[index-1];target.gbase8a={exportBaseline:{file:root.querySelector('[data-field=gbase8aBaselineFile]').value.trim(),sha256:root.querySelector('[data-field=gbase8aBaselineSha256]').value.trim().toLowerCase()}};}if(target.product==='QDRANT'){const root=index===0?$('primary-messaging'):document.querySelectorAll('#extra-targets .messaging-settings')[index-1];target.qdrant={dimensions:root.querySelector('[data-field=qdrantDimensions]').valueAsNumber};}if(messagingProduct(target.product)||providedJdbc(target.product)||providedAnalytical(target.product)){
  const root=index===0?$('primary-messaging'):document.querySelectorAll('#extra-targets .messaging-settings')[index-1];
  if(messagingProduct(target.product))target.messaging=messageSettings(root,target.product);
  if(providedJdbc(target.product))target.connectorKind='JDBC';
  if(providedAnalytical(target.product))target.connectorKind='ANALYTICAL';
  if(providedMessage(target.product)||providedJdbc(target.product)||providedAnalytical(target.product))target.connectorOptions=Object.fromEntries(
   [...root.querySelectorAll('[data-connector-option]')].filter(field=>field.value.trim())
    .map(field=>[field.dataset.connectorOption,field.value.trim()]));
 }});
 for(const target of targets)if(providedFile(target.product))target.connectorKind='FILE_SNAPSHOT';
 const journal={mode:f.journalMode.value,maxBytes:Number(f.journalMaxMiB.value)*1024*1024,namespace:'sync_log'};if(journal.mode==='EXTERNAL')Object.assign(journal,{product:f.journalProduct.value,namespace:f.journalNamespace.value.trim()});
 if(f.automaticFailover.checked&&automaticFailoverAvailable())
  Object.assign(journal,{replicateLocalJournal:true,automaticFailover:true});
 const mysqlStartGtidSet=f.mysqlStartGtidSet.value.trim();
 const sourceTables=window.RivomeshConnections?.wizardSelectedTables();
 return {formatVersion:1,pipelineId:f.jobId.value.trim(),nodeId:'console-worker',source,databases:dbs,targets,journal,...wizardRuntimeSettings(f),
         ...(gaussDdlPolicyAvailable()?{gaussDdlPolicy:f.gaussDdlPolicy.value}:{}),
         ...(sourceTables&&Object.keys(sourceTables).length?{sourceTables}:{}),
         ...(source.type==='MYSQL'&&mysqlStartGtidSet?{mysqlStartGtidSet}:{})};}
function connectionBindingsForCreate(){const bindings=window.RivomeshConnections?.wizardBinding();return bindings?{bindings}:{};}
Object.assign(messages.zh,{
 CONNECTION_TASK_REFERENCES_REQUIRED:'请选择源、每个目标和所需日志的已保存连接。',
 CONNECTION_TASK_INLINE_CREDENTIAL:'请在连接详情维护账号和凭证。',
 CONNECTION_TASK_INLINE_ENDPOINT:'请在连接详情维护连接地址。'
});
Object.assign(messages.en,{
 CONNECTION_TASK_REFERENCES_REQUIRED:'Choose saved connections for the source, each destination and any external journal.',
 CONNECTION_TASK_INLINE_CREDENTIAL:'Manage accounts and credentials on saved connections.',
 CONNECTION_TASK_INLINE_ENDPOINT:'Manage endpoints on saved connections.'
});
function taskCreation(){
 return {route:'/v1/tasks',body:{config:configFromForm(),...connectionBindingsForCreate(),...ownerSelection()}};
}
function connectionBindingPreview(){const value=connectionBindingsForCreate().bindings;return value?{connectionBindings:value}:{};}
let projectionPreviewGeneration=0;
function resetWizardProjection(){
 projectionPreviewGeneration++;
 $('wizard-projection').replaceChildren();
 $('preview-wizard-projection').disabled=false;
}
$('preview-wizard-projection').onclick=async()=>{
 if(step!==2||!$('create-dialog').open||!can('TASK_CREATE'))return;
 const generation=++projectionPreviewGeneration,button=$('preview-wizard-projection'),root=$('wizard-projection');
 button.disabled=true;root.replaceChildren(text('p',t('pending'),'subtle'));
 try{
  const result=await api('/tasks/preview-mapping',{method:'POST',
   headers:{'Content-Type':'application/json','X-Request-ID':requestId()},
   body:JSON.stringify({config:configFromForm(),...connectionBindingsForCreate(),...ownerSelection()})});
  if(generation!==projectionPreviewGeneration||step!==2||!$('create-dialog').open)return;
  renderMappingPreview(root,result);
 }catch(error){
  if(generation===projectionPreviewGeneration&&step===2&&$('create-dialog').open)
   root.replaceChildren(text('p',error.message,'error'));
 }finally{if(generation===projectionPreviewGeneration)button.disabled=false;}
};
function wizardAdviceConnections(){
 const f=$('create-form').elements,bindings=connectionBindingsForCreate().bindings;
 return {source:bindings?.source,sink:bindings?.targets?.[f.targetId.value.trim()]};
}
$('wizard-advice').onclick=()=>{
 const f=$('create-form').elements,{source,sink}=wizardAdviceConnections();
 if(!source||!sink||!session?.workspaceAdviceAvailable||step!==2)return;
 window.RivomeshWorkspaceAdvice?.open({source,sink,applyDraft:payload=>{
  const current=wizardAdviceConnections();
  const matches=(pin,received)=>pin?.id===received.id&&pin?.revision===received.revision;
  const validMode=[...f.syncMode.options].some(option=>option.value===payload.draft.syncMode&&!option.disabled);
  const validPolicy=!f.businessStructurePolicy.disabled||payload.draft.businessStructurePolicy==='CREATE_IF_MISSING';
  if(!$('create-dialog').open||step!==2||!matches(current.source,payload.source)
     ||!matches(current.sink,payload.sink)||!validMode||!validPolicy){
   notify(t('adviceDraftScopeChanged'));
   return false;
  }
  f.syncMode.value=payload.draft.syncMode;
  f.businessStructurePolicy.value=payload.draft.businessStructurePolicy;
  targetMode();
  showStep();
  return true;
 }});
};
Object.assign(messages.zh,{adviceDraftScopeChanged:'当前表单的连接或可选模式已变化。请用当前配置重新获取建议。'});
Object.assign(messages.en,{adviceDraftScopeChanged:'The current connections or available modes changed. Request advice for the current form.'});
function clearWizardErrors(){
 $('create-error').textContent='';
 $('wizard-source-scope-error').textContent='';
}
function renderTaskPlan(root,config,bindings,includeRuntime=false){
 const source=config.source||{},product=id=>window.RivomeshConnections?.productLabel(id)||id;
 const type=source.type||'MYSQL';
 const lines=[];
 const scope=config.sourceTables&&Object.keys(config.sourceTables).length
  ?Object.entries(config.sourceTables).flatMap(([namespace,tables])=>tables.map(table=>namespace+'.'+table))
  :source.oracle?.tables?.length?source.oracle.tables
  :source.sqlserver?.tables?.length?source.sqlserver.tables
  :config.databases||[];
 const message=source.kafka||source.redisStreams||source.natsJetStream||source.pulsar||source.rabbitQueue
  ||source.rabbitStream||source.rocketmq||source.artemis||source.classic||source.emqx||source.ibmMq;
 const resource=message&&(message.topic||message.stream||message.queue);
 const consumer=message&&(message.groupId||message.durable||message.subscription||message.consumer);
 const sourceScope=type==='GAUSSDB'&&config.sourceTables&&scope.length>12
  ?[...Object.keys(config.sourceTables),t('gaussScopeTableCount')+' '+scope.length]:scope;
 lines.push([t('sourceEngine'),[...new Set([product(type),bindings?.source?.id,source.database,resource,consumer,...sourceScope].filter(Boolean))].join(' · ')]);
 const start=config.mysqlStartGtidSet||source.gaussdbCdc?.startCsn||source.gaussdbCdc?.startLsn||source.postgresql?.startLsn||source.sqlserver?.startLsn||source.oracle?.startScn;
 const startLabel=start||(source.oracle?.startCut?t('wizardSavedSourceCut')
  :message?.start?t(message.start==='EARLIEST'?'wizardStartEarliest':'wizardStartLatest')
  :['PULSAR','RABBITMQ_STREAM'].includes(type)?t('wizardStartEarliest')
  :message?t('wizardStartQueue'):t('wizardStartDefault'));
 lines.push([t('wizardStartupPosition'),source.gaussdbCdc?.slot?source.gaussdbCdc.slot+' · '+startLabel:startLabel]);
 if(config.gaussDdlPolicy)lines.push([t('gaussDdlPolicy'),
  t(config.gaussDdlPolicy==='REVIEW'?'gaussDdlPolicyReview':'gaussDdlPolicyAuto')]);
 for(const target of config.targets||[config.target].filter(Boolean)){
  const id=target.product||target.type||'';
  const details=[product(id),bindings?.targets?.[target.id]?.id,t('mode_'+(target.syncMode||'SNAPSHOT_AND_INCREMENTAL'))];
  for(const [sourceName,namespace] of Object.entries(target.mappings||{}))details.push(sourceName+' → '+namespace);
  if(target.schema)details.push(target.schema);
  if(!messagingProduct(id)){
   details.push(t('structurePolicy_'+(target.businessStructurePolicy||'CREATE_IF_MISSING')));
   for(const route of target.tableRoutes||[]){
    let mapping=route.sourceDatabase+'.'+route.sourceTable+' → '+route.targetNamespace+'.'+route.targetTable;
    if(route.shardKey&&route.shardCount){
     const bucket=route.shardBucket==null?'':', '+t('wizardRouteShardBucket')+' '+route.shardBucket;
     mapping+=' ('+t('wizardRouteShard')+' '+route.shardKey+' × '+route.shardCount+bucket+')';
    }
    if(route.shardSchemas?.length)mapping+=' · '+route.shardSchemas.join(', ');
    details.push(mapping);
   }
  }else{
   const destination=target.messaging;
   if(destination)details.push(destination.topic||destination.stream||destination.physicalTopic?.topicId);
  }
  lines.push([t('targetInstance')+(target.id?' · '+target.id:''),details.filter(Boolean).join(' · ')]);
 }
 if(includeRuntime)lines.push([t('wizardRuntimeSettings'),Object.entries(pipelineRuntimeDefaults).map(([key,fallback])=>
  t(({chunkSize:'configurationChunk',pollIntervalMillis:'configurationPoll',retryDelayMillis:'configurationRetry'})[key])
   +' '+(config[key]??fallback)).join(' · ')]);
 const summary=text('dl','');
 for(const [label,value] of lines){
  const row=text('div','');row.append(text('dt',label),text('dd',value));summary.append(row);
 }
 root.replaceChildren(summary);
}
function renderWizardPlan(config){
 renderTaskPlan($('wizard-plan-summary'),config,connectionBindingsForCreate().bindings,true);
}
function showStep(){updateGaussDdlPolicy();resetWizardProjection();const advice=wizardAdviceConnections();$('wizard-advice').classList.toggle('hidden',!session?.workspaceAdviceAvailable||!advice.source||!advice.sink);$('create-dialog-body').scrollTop=0;[0,1,2].forEach(i=>{$('step-'+i).classList.toggle('hidden',i!==step);$('step-label-'+i).classList.toggle('current',i===step);});$('previous-step').disabled=step===0;$('next-step').classList.toggle('hidden',step===2);$('save-task').classList.toggle('hidden',step!==2);if(step===1){mappingFields();window.RivomeshConnections?.syncWizard();}if(step===2){const config=configFromForm();renderWizardPlan(config);const plan=maskPlan({...config,...connectionBindingPreview()});$('plan-preview').textContent=JSON.stringify(taskPlacementEnabled()?{...ownerSelection(),config:plan}:plan,null,2);}}
function notifyPlacement(task){
 if(task.action!=='CREATE'||!task.requestId){notify(t(globalTasks()?'accepted':'created'));return;}
 const message=$('notice'),receipt=text('button',t('ratisNodeCommandReceipt'),'quiet');
 receipt.type='button';
 receipt.onclick=async()=>{
  try{
   const latest=await api('/tasks/'+encodeURIComponent(task.taskId)+'/control-commands/'+encodeURIComponent(task.requestId));
   notifyPlacement(latest);
  }catch(error){notify(error.message);}
 };
 notify(explain(task.code));message.append(' ',receipt);
}
$('next-step').onclick=async()=>{
 clearWizardErrors();
 if(step===0&&wizardSource()==='GAUSSDB'){
  const button=$('next-step'),f=$('create-form').elements;
  const needsExpansion=f.sourceScope.value==='DATABASE'||(f.sourceScope.value==='NAMESPACE'&&wizardGaussMode()!=='SNAPSHOT');
  if(needsExpansion){
   button.disabled=true;
   $('wizard-source-tables').textContent=t('gaussScopeLoading');
   try{if(!await window.RivomeshConnections?.expandGaussScope())return;}
   catch(error){$('wizard-source-scope-error').textContent=error.message;return;}
   finally{button.disabled=false;window.RivomeshConnections?.renderSourceScope();}
  }
 }
 if(!validateStep(step))return;
 step++;showStep();
};$('previous-step').onclick=()=>{clearWizardErrors();step=Math.max(0,step-1);showStep();};$('new-task').onclick=openCreate;$('close-create').onclick=()=>{$('create-dialog').close();clearDraft();};
$('create-form').addEventListener('submit',async e=>{e.preventDefault();if(step!==2)return;clearWizardErrors();for(let i=0;i<2;i++)if(!validateStep(i)){step=i;showStep();if($('wizard-source-scope-error').textContent)$('create-form').elements.sourceScope.focus();return;}const button=$('save-task');button.disabled=true;try{const {route,body}=taskCreation();const task=await api(route,{method:'POST',headers:{'Content-Type':'application/json','X-Request-ID':requestId()},body:JSON.stringify(body)});selected=task.id||task.taskId;$('create-dialog').close();clearDraft();clearTaskPages();notifyPlacement(task);await refresh();}catch(error){$('create-error').textContent=error.message;}finally{button.disabled=false;}});
function establishSession(path,options){
 forgetSession();const generation=sessionGeneration;
 return queueAuth(async()=>{if(generation!==sessionGeneration)return;try{
  session=await api(path,options);
  $('login-dialog').close();$('login-error').textContent='';
  await refresh(true);
 }catch(error){if(generation===sessionGeneration||error.code==='UNAUTHORIZED')$('login-error').textContent=error.message;showLogin();throw error;}});
}
function signIn(credential){
 return establishSession('/session',{method:'POST',headers:{Authorization:'Bearer '+credential}});
}
function signInPassword(id,password){
 return establishSession('/session/password',loginOptions({id,password}));
}
function loginOptions(body){
 return {method:'POST',headers:{'Content-Type':'application/json','X-Request-ID':requestId()},body:JSON.stringify(body)};
}
$('query-workspace-nav').onclick=()=>{
 if(session?.sqlWorkspaceAvailable){if(can('ACCOUNT_ADMIN'))window.RivomeshSqlWorkspace?.open();}
 else window.RivomeshConnectionQueryWorkspace?.openPicker();
};
$('workspace-advice-nav').onclick=()=>window.RivomeshWorkspaceAdvice?.open();
$('workspace-writes-nav').onclick=()=>window.RivomeshWorkspaceWrites?.open();
$('login-method-toggle').onclick=()=>{passwordLogin=!passwordLogin;$('login-error').textContent='';renderAccessSetup();};
$('login-password-form').onsubmit=event=>{
 event.preventDefault();
 const password=$('login-password').value;
 $('login-password').value='';
 signInPassword($('login-account').value,password).catch(()=>{});
};
$('login-claim-form').onsubmit=async event=>{
 event.preventDefault();
 const form=event.currentTarget,button=form.querySelector('button');
 if(button.disabled)return;
 const body={id:$('login-claim-id').value,password:$('login-claim-password').value,code:$('login-claim-code').value};
 $('login-claim-code').value='';$('login-claim-password').value='';
 button.disabled=true;$('login-error').textContent='';
 try{
  await queueAuth(()=>api('/setup',loginOptions(body)));
  accessSetup={managed:true,required:false};passwordLogin=true;
  $('login-account').value=body.id;renderAccessSetup();
  $('login-error').textContent=t('loginClaimed');$('login-password').focus();
 }catch(error){
  $('login-error').textContent=error.message;
  if(error.code==='RATIS_SETUP_ALREADY_CLAIMED')loadAccessSetup();
 }finally{button.disabled=false;}
};
$('login-form').addEventListener('submit',e=>{
 e.preventDefault();const credential=$('token').value;$('token').value='';signIn(credential).catch(()=>{});
});
$('login-dialog').addEventListener('cancel',e=>e.preventDefault());$('logout').onclick=()=>{forgetSession();showLogin();sessionChannel?.postMessage({type:'signed-out'});queueAuth(revokeBrowserSession).catch(error=>notify(error.message));};$('language').onclick=()=>{lang=lang==='zh'?'en':'zh';localStorage.setItem('rivomesh-language',lang);translate();renderAccessSetup();};
function viewTitle(name){return t(viewTitleKeys[name]||name);}
function view(name){
 const changed=name!==activeView;
 if(changed){
  clusterTaskOpenTicket++;$('cluster-task-lookup-result').textContent='';
  if(activeView==='accounts')window.RivomeshAccounts?.close();
  if(activeView==='audit')window.RivomeshAudit?.close();
 }
 activeView=name;
 for(const item of ['tasks','adapters','nodes','connections','query-workspace','accounts','audit','operations']){
  const current=name===item, navigation=$(item+'-nav');
  $(item+'-view').classList.toggle('hidden',!current);
  navigation.classList.toggle('active',current);
  if(current)navigation.setAttribute('aria-current','page');
  else navigation.removeAttribute('aria-current');
 }
 $('page-title').textContent=viewTitle(name);
 mountClusterTaskCatalog();
 window.RivomeshVoters?.setVisible(name==='nodes');
 window.RivomeshConnections?.setVisible(name==='connections');
 window.RivomeshSqlWorkspace?.setVisible(name==='query-workspace');
 if(name==='query-workspace')$('main-content').focus();
 else if(changed&&Object.hasOwn(viewTitleKeys,name))$('page-title').focus();
}

Object.assign(messages.zh,{runtime:'运行核心',targetId:'目标标识',addTarget:'+ 添加目标实例',removeTarget:'移除此目标',journal:'持久日志',journalMode:'同步日志存储',journalLocal:'本地持久卷（默认，内嵌 H2）',journalExternal:'外部数据库（可选）',journalHelp:'任务日志保存快照和增量事件。Ratis 控制集群使用独立存储。本地模式从原持久卷续传。需要在原卷丢失后续传时，可为已配置数据组的事务型任务导入内置日志复制配置，也可选择外部数据库。',journalQuota:'逻辑负载配额（MiB）',subscriptions:'目标投递状态',acknowledged:'已确认事务序号',resume_target:'恢复此目标',TARGET_RESUME_REQUESTED:'已允许该目标重试原事务。',PARTIAL_FAILURE:'部分目标暂停',ERROR:'源端已阻断',DISCOVERY:'发现对象',PAUSE_PENDING_TARGET_FENCE:'共享暂停已保存，部分目标的隔离尚未确认。',LOCAL_JOURNAL_MIGRATION_REQUIRED:'本机日志只能使用控制台托管目录。导入旧 CLI 日志需要迁移计划；新建任务请删除 journal.path，外部日志不受此限制。',databaseListInvalid:'请使用逗号分隔不同的 database；每项不能为空。',targetIdDuplicate:'每个目标需要不同的标识。',mysqlSourceRequirements:'支持有主键和无主键 InnoDB 表、JSON 和受支持的生成列。请启用 GTID 和 ROW/FULL，并为全量快照授予短时读锁权限。',sourceDatabase:'源数据库（多个用逗号分隔）',targetHelp:'逐库填写目标命名空间。可以添加多个目标，保存后先检查连接与对象。',currentLimit:'各目标独立投递和恢复。使用已有目标表前，请检查结构和空表要求。业务唯一索引按目标策略处理，接管前请校验并恢复所需约束。',step1:'02 · 目标与日志',previewScope:'MySQL → 多种事务目标'});
Object.assign(messages.en,{runtime:'Runtime',targetId:'Target ID',addTarget:'+ Add target instance',removeTarget:'Remove target',journal:'Durable journal',journalMode:'Synchronization journal storage',journalLocal:'Local persistent volume (default, embedded H2)',journalExternal:'External database (optional)',journalHelp:'The task journal stores snapshots and change events. The Ratis control cluster uses separate storage. Local journals resume from the original volume. To recover after volume loss, import a built-in journal replication profile for a transactional task on a configured data group, or choose an external database.',journalQuota:'Logical payload quota (MiB)',subscriptions:'Target deliveries',acknowledged:'Acknowledged transaction sequence',resume_target:'Resume this target',TARGET_RESUME_REQUESTED:'This target may retry its original transaction.',PARTIAL_FAILURE:'Target paused',ERROR:'Source blocked',DISCOVERY:'Discovering objects',PAUSE_PENDING_TARGET_FENCE:'Shared pause saved; some target fences remain unconfirmed.',LOCAL_JOURNAL_MIGRATION_REQUIRED:'Local journals must use the console-managed directory. Existing CLI journals need a migration plan; omit journal.path for new tasks. External journals are unaffected.',databaseListInvalid:'Use comma-separated, distinct, nonempty database names.',targetIdDuplicate:'Each target needs a distinct ID.',mysqlSourceRequirements:'Keyed and keyless InnoDB tables, JSON and supported generated columns are accepted. Enable GTID and ROW/FULL, and grant short snapshot-lock privileges.',sourceDatabase:'Source databases (comma-separated)',targetHelp:'Map each database to a target namespace. You can add more targets. Check connections and objects after saving.',currentLimit:'Targets deliver and recover independently. Check structure and empty-table requirements before using existing tables. Review business indexes and restore required constraints before takeover.',step1:'02 · Targets & journal',previewScope:'MySQL → Transactional targets'});
let extraTargetCounter=1;
Object.assign(messages.zh,{
 sourceEngine:'源产品',sourceJdbc:'源 JDBC URL',pgDatabase:'PostgreSQL 数据库',pgSchemas:'源 Schema（逗号分隔）',pgPublication:'逻辑发布名称',pgSlotPrefix:'逻辑槽前缀',pgFailoverSlot:'使用可切换逻辑槽',pgSecondaryIndexes:'采集 PostgreSQL 二级索引供目标审核',
 openGaussDatabase:'openGauss 数据库',openGaussSourceRequirements:'当前档案为 openGauss 7.0.0-RC3 单主、PG 兼容及 UTF-8。启用逻辑 WAL、订阅功能，为选定表建立显式发布，并设置 REPLICA IDENTITY FULL。',
 OPENGAUSS_LOGICAL_SETTINGS:'openGauss 逻辑采集设置',OPENGAUSS_LOGICAL_PRIMARY_OBSERVED:'已读取 openGauss 逻辑主库设置',
 OPENGAUSS_LOGICAL_PRIMARY_REQUIRED:'检查主库、PG 兼容、UTF-8、wal_level 和 enable_subscription。',
 OPENGAUSS_EXPLICIT_PUBLICATION_REQUIRED:'请选择包含指定业务表的发布，启用 INSERT、UPDATE、DELETE 和 TRUNCATE。',
 OPENGAUSS_FULL_REPLICA_IDENTITY_REQUIRED:'请为发布中的表设置 REPLICA IDENTITY FULL。',
 OPENGAUSS_REQUIRED_WAL_UNAVAILABLE:'原逻辑槽缺失或所需 WAL 不可用。保留日志与目标回执，评估恢复原库或重新建立基线。',
 pgSourceRequirements:'PostgreSQL 17.12 和 18.7 已验证，17.12 覆盖当前 18 种已实现目标。填写可写主库的地址、数据库及发布名称。切主续传需使用稳定写入入口和已同步逻辑槽。创建后先执行检查。',
 sqlServerSourceRequirements:'2017、2019、2022 和 2025 已通过本机功能验收。请在执行节点安装 SQL Server JDBC 驱动，并为选定表和快照标记表启用 CDC。',
 uniqueIndexPolicy:'业务唯一索引策略',uniquePolicy_DOWNGRADE_BUSINESS:'转成普通索引（默认）',uniquePolicy_PRESERVE:'按目标能力保留唯一约束',
 targetReceiptSchema:'回执 schema',targetReceiptDatabase:'回执数据库',journalNamespaceLabel:'日志命名空间',
 sqlServerStartLsn:'历史 CDC 提交 LSN（可选）',sqlServerStartDatabaseGuid:'历史 LSN 所属的数据库 GUID',
 SQLSERVER_HISTORICAL_START_IDENTITY_REQUIRED:'指定历史起点时，请同时填写 20 位十六进制 LSN 和原库 GUID。',
 SQLSERVER_HISTORICAL_START_UNSUPPORTED_PROFILE:'历史 LSN 用于仅增量的消息目标。',
 SQLSERVER_HISTORICAL_START_DATABASE_CHANGED:'连接的 SQL Server 数据库与历史 LSN 所属数据库不一致。',
 SQLSERVER_HISTORICAL_START_BOUNDARY_UNAVAILABLE:'CDC 保留窗口中找不到此提交 LSN。',
 sqlServerDatabase:'SQL Server 数据库',sqlServerTables:'源表（schema.table，每行一张）',sqlServerFence:'CDC 快照标记表',sqlServerTableListInvalid:'填写 1–200 张互不重复的源表，标记表必须独立。',
 oraclePdb:'可写 PDB 名称',oracleRootService:'CDB 根服务（归档读取）',oraclePdbService:'PDB 服务（读取快照）',oracleTables:'源表（大写 OWNER.TABLE，每行一张）',
 oracleSourceRequirements:'当前已验证单 PDB 归档采集。Agent 需安装 Oracle JDBC 驱动。填写 CDB 根和可写 PDB 两个服务，并配置归档模式与全列补充日志。OceanBase 目标使用 MySQL 模式业务租户。Gauss 目标使用 openGauss A 模式。创建后先执行检查。',
 OCEANBASE_ORACLE_BINARY_COLLATION_REQUIRED:'Oracle 源需要能区分大小写和尾部空格的 utf8mb4_0900_bin。请核对 OceanBase 版本和租户。',
 OPENGAUSS_ORACLE_MODE_A_REQUIRED:'Oracle 源的 Gauss 目标需要 openGauss A 模式数据库。请核对版本和数据库兼容模式。',
 OPENGAUSS_ORACLE_TEXT_KEY_COLLATION_REQUIRES_PLAN:'已有目标的文本主键需使用 C 排序规则的 VARCHAR。先检查并迁移目标表结构。',
 oracleVirtualNumeric:'同步受支持的数值虚拟列',oracleTableListInvalid:'填写 1–200 张不重复的表，每张表使用大写 OWNER.TABLE。',sourceJdbcInvalid:'请填写该源数据库的 JDBC URL。'
});
Object.assign(messages.en,{
 sourceEngine:'Source product',sourceJdbc:'Source JDBC URL',pgDatabase:'PostgreSQL database',pgSchemas:'Source schemas (comma-separated)',pgPublication:'Logical publication',pgSlotPrefix:'Logical slot prefix',pgFailoverSlot:'Use a failover logical slot',pgSecondaryIndexes:'Capture PostgreSQL secondary indexes for target review',
 openGaussDatabase:'openGauss database',openGaussSourceRequirements:'Use an openGauss 7.0.0-RC3 PG-compatible UTF-8 primary. Enable logical WAL and subscriptions. Create an explicit publication with REPLICA IDENTITY FULL on every selected table.',
 OPENGAUSS_LOGICAL_SETTINGS:'openGauss logical capture settings',OPENGAUSS_LOGICAL_PRIMARY_OBSERVED:'Observed openGauss logical-primary settings',
 OPENGAUSS_LOGICAL_PRIMARY_REQUIRED:'Check the primary, PG compatibility, UTF-8, wal_level and enable_subscription.',
 OPENGAUSS_EXPLICIT_PUBLICATION_REQUIRED:'Use an explicit table publication with INSERT, UPDATE, DELETE and TRUNCATE enabled.',
 OPENGAUSS_FULL_REPLICA_IDENTITY_REQUIRED:'Set REPLICA IDENTITY FULL on each published table.',
 OPENGAUSS_REQUIRED_WAL_UNAVAILABLE:'The original logical slot or required WAL is unavailable. Preserve journal and target receipts before restoring the source or planning a new baseline.',
 pgSourceRequirements:'Verified on PostgreSQL 17.12 and 18.7. PostgreSQL 17.12 covers all 18 implemented destinations. Provide the writable primary address, database and publication. Failover needs a stable writer endpoint and a synchronized logical slot. Run Check after creating the task.',
 sqlServerSourceRequirements:'Local functional tests cover 2017, 2019, 2022 and 2025. Install Microsoft JDBC on the execution node and enable CDC on the selected tables and snapshot fence table.',
 uniqueIndexPolicy:'Business unique index policy',uniquePolicy_DOWNGRADE_BUSINESS:'Convert to ordinary indexes (default)',uniquePolicy_PRESERVE:'Preserve supported unique constraints',
 targetReceiptSchema:'Receipt schema',targetReceiptDatabase:'Receipt database',journalNamespaceLabel:'Journal namespace',
 sqlServerStartLsn:'Historical CDC commit LSN (optional)',sqlServerStartDatabaseGuid:'Database GUID for the historical LSN',
 SQLSERVER_HISTORICAL_START_IDENTITY_REQUIRED:'Enter both the 20-digit hexadecimal LSN and the original database GUID.',
 SQLSERVER_HISTORICAL_START_UNSUPPORTED_PROFILE:'Historical LSNs require incremental-only message targets.',
 SQLSERVER_HISTORICAL_START_DATABASE_CHANGED:'The connected SQL Server database differs from the database that supplied the LSN.',
 SQLSERVER_HISTORICAL_START_BOUNDARY_UNAVAILABLE:'The CDC retention window no longer contains this commit LSN.',
 sqlServerDatabase:'SQL Server database',sqlServerTables:'Source tables (schema.table, one per line)',sqlServerFence:'CDC snapshot fence table',sqlServerTableListInvalid:'Enter 1–200 distinct source tables and a separate snapshot fence.',
 oraclePdb:'Writable PDB name',oracleRootService:'CDB root service (archive capture)',oraclePdbService:'PDB service (snapshot reads)',oracleTables:'Source tables (uppercase OWNER.TABLE, one per line)',
 oracleSourceRequirements:'Use the validated single-PDB archive capture profile. Install Oracle JDBC on the Agent. Supply the CDB root and writable PDB services with archive mode and all-column supplemental logging. Use a MySQL-mode user tenant for OceanBase and an openGauss A-mode database for Gauss. Run Check after creating the task.',
 OCEANBASE_ORACLE_BINARY_COLLATION_REQUIRED:'Oracle sources require utf8mb4_0900_bin with distinct case and trailing spaces. Check the OceanBase version and tenant.',
 OPENGAUSS_ORACLE_MODE_A_REQUIRED:'Oracle sources require an openGauss A-mode database for the Gauss target. Check the version and database compatibility mode.',
 OPENGAUSS_ORACLE_TEXT_KEY_COLLATION_REQUIRES_PLAN:'Existing target text keys need VARCHAR with C collation. Review and migrate the target table first.',
 oracleVirtualNumeric:'Sync supported numeric virtual columns',oracleTableListInvalid:'Enter 1–200 distinct tables using uppercase OWNER.TABLE.',sourceJdbcInvalid:'Enter a JDBC URL for this source engine.'
});
function wizardSource(){return $('create-form').elements.sourceType.value;}
function wizardGaussMode(){
 if(wizardSource()!=='GAUSSDB')return null;
 const mode=$('create-form').elements.gaussSourceProfile.value;
 if(mode==='SNAPSHOT')return mode;
 const topology=window.RivomeshConnections?.wizardGaussSource()?.topology;
 if(topology==='DISTRIBUTED')return mode==='FULL_AND_INCREMENTAL'?'CN_FULL':'CN_INCREMENTAL';
 if(mode==='FULL_AND_INCREMENTAL')return 'CENTRALIZED_B_FULL';
 return topology==='DISTRIBUTED_DN'?'DISTRIBUTED':'CENTRALIZED_B';
}
function gaussSourceFields(){
 const f=$('create-form').elements;
 const enabled=wizardSource()==='GAUSSDB',probe=window.RivomeshConnections?.wizardGaussSource();
 const mode=f.gaussSourceProfile.value,canStream=mode!=='SNAPSHOT',cn=probe?.topology==='DISTRIBUTED';
 $('gauss-source-profile').hidden=!enabled;
 $('gauss-cn-guide').hidden=!enabled||!cn;
 $('gauss-lsn-guide').hidden=!enabled||!['CENTRALIZED','DISTRIBUTED_DN'].includes(probe?.topology);
 if(enabled&&cn)updateGaussCnGuide(f);
 $('wizard-reload-gauss-source').hidden=!probe||Boolean(probe.loading);
 f.gaussSourceProfile.disabled=!enabled;
 for(const option of f.gaussSourceProfile.options){
  option.disabled=option.value==='INCREMENTAL'?probe?.incremental!==true
   :option.value==='FULL_AND_INCREMENTAL'?probe?.fullAndIncremental!==true:probe?.snapshot===false;
 }
 $('gauss-incremental-fields').hidden=!enabled||!canStream;
 for(const field of [f.gaussStartSlot,f.gaussStartLsn,f.gaussDedicatedSlot])field.disabled=!enabled||!canStream;
 $('gauss-cs-port').hidden=f.gaussReplicationPort.disabled=!enabled||!canStream||!cn;
 const positionLabel=$('gauss-position-label');
 positionLabel.dataset.i18n=cn?'gaussStartCsn':'pgStartLsn';positionLabel.textContent=t(positionLabel.dataset.i18n);
 f.gaussStartLsn.maxLength=cn?20:17;
 f.gaussStartLsn.placeholder=cn?'1056527776':'0/16B6E40';
 const database=f.sourceScope.querySelector('option[value=DATABASE]');
 database.hidden=database.disabled=!enabled;
 if(!enabled&&f.sourceScope.value==='DATABASE')f.sourceScope.value='NAMESPACE';
 const schema=f.sourceScope.querySelector('option[value=NAMESPACE]');
 schema.dataset.i18n=enabled?'gaussScopeSchemas':'wizardScopeNamespace';schema.textContent=t(schema.dataset.i18n);
 const status=probe?.loading?'gaussDetecting':probe?.error?'gaussProbeFailed':
  ({CENTRALIZED:'gaussDetectedCentralized',DISTRIBUTED:'gaussDetectedCoordinator',DISTRIBUTED_DN:'gaussDetectedDn',
    STANDALONE:'gaussDetectedStandalone',UNCONFIRMED:'gaussProbeFailed'})[probe?.topology]||'gaussPickConnection';
 const probeError={
  CONNECTION_AUTHENTICATION_REJECTED:'gaussProbeAuth',
  CONNECTION_NETWORK_UNAVAILABLE:'gaussProbeNetwork',
  CONNECTION_TIMEOUT:'GAUSSDB_SLOT_PROBE_TIMEOUT',
  CONNECTION_REVISION_CHANGED:'gaussProbeRevision',
  CONNECTION_ROLE_UNAVAILABLE:'gaussProbeRole',
  CONNECTION_PROFILE_MISMATCH:'GAUSSDB_SLOT_PROBE_PROFILE_UNSUPPORTED'
 }[probe?.error];
 const issue=probeError||probe?.cnIssue
  ||(probe?.topology==='CENTRALIZED'&&!probe.incremental?'gaussIncrementalUnavailable':null);
 $('gauss-source-status').textContent=[t(status),probe?.nodeName?'· '+probe.nodeName:'',
  probe?.cnPinnedFirstAddress?t('gaussCnPinnedFirstAddress'):'',issue?t(issue):'',
  probe?.incremental&&probe.databaseEncoding==='SQL_ASCII'?t('gaussSqlAsciiInfo'):'',
  probe?.captureRoleIssue?t(probe.captureRoleIssue):''].filter(Boolean).join(' ');
 const slots=probe?.slots||[],slotList=$('gauss-slot-options');
 slotList.replaceChildren(...slots.map(slot=>{const option=text('option',slot.csn||slot.lsn||t('gaussCnSlotCsnUnverified'));option.value=slot.name;return option;}));
 renderGaussFieldHelp();
 updateGaussSlotStatus(f);
 renderGaussProvision();
}
function updateGaussSlotStatus(form){
 const probe=window.RivomeshConnections?.wizardGaussSource(),slots=probe?.slots||[];
 const cn=probe?.topology==='DISTRIBUTED',name=form.gaussStartSlot.value.trim();
 const selected=slots.find(slot=>slot.name===name);
 const slotIssue=Object.hasOwn(probe?.slotProblems||{},name)?probe.slotProblems[name]:null;
 const missing=name&&!selected&&/^[a-z_][a-z0-9_]{0,62}$/.test(name)&&!probe?.moreSlots;
 const message=probe?.slotError||slotIssue
  ||(cn&&selected?.csn?'gaussCnSlotVerified':cn&&selected?'gaussCnSlotNeedsDn':null)
  ||(selected?.lsn?'gaussLsnSlotVerified':null)
  ||(missing?'gaussSlotNotFound':probe?.slotIssue)
  ||(probe?.moreSlots?'gaussSlotPartialInventory':null)
  ||(slots.length?(cn?'gaussCnSlotHint':'gaussSlotHint'):(cn?'gaussCnSlotNone':'gaussSlotNone'));
 const catalogIssues=!name&&!slots.length&&!probe?.slotError&&probe?.slotIssue
  ?[...new Set([probe.slotIssue,...Object.values(probe.slotProblems||{})])]:[message];
 let status=catalogIssues.map(t).join(' ').replace('{csn}',selected?.csn||'').replace('{lsn}',selected?.lsn||'');
 if(cn&&selected?.observedCsn)status+=' '+t('gaussCnSlotObserved').replace('{csn}',selected.observedCsn);
 const feedback=$('gauss-slot-status');
 feedback.hidden=wizardSource()!=='GAUSSDB'||probe?.incremental!==true;
 feedback.textContent=feedback.hidden?'':status;
 const help=$('gauss-position-help');
 help.textContent=t(cn?'gaussCnPositionHelp':'gaussLsnPositionHelp');
 help.dataset.i18n=cn?'gaussCnPositionHelp':'gaussLsnPositionHelp';
 help.hidden=!['DISTRIBUTED','CENTRALIZED','DISTRIBUTED_DN'].includes(probe?.topology);
}
function gaussDnSlotSql(slot){
 const bySlot=/^[a-z_][a-z0-9_]{0,62}$/.test(slot)?"\n   AND slot_name = ''"+slot+"''":'';
 return `EXECUTE DIRECT ON DATANODES
'SELECT pg_catalog.current_setting(''pgxc_node_name'') AS dn,
        slot_name, confirmed_csn::text AS confirmed_csn,
        active, restart_lsn
 FROM pg_catalog.pg_get_replication_slots()
 WHERE plugin = ''mppdb_decoding''
   AND slot_type = ''logical''
   AND NOT dummy_standby${bySlot}
   AND datoid = (
     SELECT oid FROM pg_catalog.pg_database
     WHERE datname = pg_catalog.current_database()
   )';`;
}
function updateGaussCnGuide(form){
 const slot=form.gaussStartSlot.value.trim(),query=$('gauss-cn-dn-slot-sql');
 const sql=gaussDnSlotSql(slot);
 if(query.textContent!==sql){
  query.textContent=sql;
  query.closest('.gauss-cn-command').querySelector('output').textContent='';
  if($('gauss-field-help').dataset.field==='position')renderGaussFieldHelp();
 }
 let defaultPort;
 try{
  const endpoint=new URL(form.pgUrl.value.slice(5).replace(/^(postgresql:\/\/[^,/?]+),[^/?]*/, '$1'));
  if(endpoint.protocol==='postgresql:'&&endpoint.hostname)defaultPort=Number(endpoint.port||5432)+1;
 }catch{/* An absent or unparseable address leaves the default rule visible. */}
 if(defaultPort>65535)defaultPort=undefined;
 const expected=defaultPort?t('gaussCnGuideDefaultPort').replace('{port}',String(defaultPort)):t('gaussReplicationPortDefault');
 const override=form.gaussReplicationPort.value;
 const caption=override?t('gaussCnGuideCustomPort').replace('{port}',override):expected;
 const sqlPort=window.RivomeshConnections?.wizardGaussSource()?.sqlPort;
 const observed=sqlPort?t('gaussCnObservedSqlPort').replace('{port}',String(sqlPort))+' ':'';
 form.gaussReplicationPort.placeholder=defaultPort?String(defaultPort):'';
 $('gauss-cn-port-default').textContent=observed+caption;
 $('gauss-cn-guide-port').textContent=observed+caption;
}

const gaussFieldHelpButtons=[...document.querySelectorAll('[data-gauss-field-help]')];
function renderGaussProvision(openHelp=false){
 const root=$('gauss-slot-provision'),status=$('gauss-slot-provision-status'),button=$('gauss-provision-slot');
 const probe=window.RivomeshConnections?.wizardGaussSource(),operation=window.RivomeshConnections?.wizardGaussProvision();
 const f=$('create-form').elements;
 const available=probe?.slots?.some(slot=>probe.topology==='DISTRIBUTED'?slot.csn:slot.lsn);
 const cnCheckIssue=probe?.topology==='DISTRIBUTED'&&[
  'GAUSSDB_CDC_CN_DN_CHECK_DENIED','GAUSSDB_SLOT_PROBE_DN_UNSUPPORTED','GAUSSDB_SLOT_PROBE_DN_UNAVAILABLE',
  'GAUSSDB_CDC_CN_DN_SLOTS_UNVERIFIED'
 ].includes(probe.cnIssue)?probe.cnIssue:null;
 $('wizard-reload-gauss-source').disabled=Boolean(operation?.busy);
 root.hidden=$('gauss-incremental-fields').hidden||(!operation&&available);
 if(root.hidden)return;
 const sameDatabase=Boolean(probe?.database)&&probe.database===f.pgDatabase.value;
 button.hidden=Boolean(operation?.ready||available||!can('ACCOUNT_ADMIN'));
 button.disabled=Boolean(operation?.busy||!sameDatabase||probe?.loading||probe?.slotError||probe?.moreSlots);
 status.textContent=operation?.busy?t('gaussSlotProvisionBusy').replace('{slot}',operation.slot):
  operation?.issue==='GAUSSDB_SLOT_CREATE_CANDIDATE_AVAILABLE'?t(operation.issue):
  operation?.issue?t('gaussSlotProvisionError').replace('{slot}',operation.slot)+' '+explain(operation.issue):
  operation?.ready?t('gaussSlotProvisionReady').replace('{slot}',operation.slot):
  probe?.slotError?explain(probe.slotError):
  cnCheckIssue?explain(cnCheckIssue):
  probe?.moreSlots?t('GAUSSDB_SLOT_CREATE_INVENTORY_INCOMPLETE'):
  probe?.slotCreatePermission===false?t('GAUSSDB_SLOT_CREATE_PERMISSION_DENIED'):
  !sameDatabase?t('GAUSSDB_SLOT_CREATE_SOURCE_CHANGED'):t('gaussSlotProvisionHelp');
 if(openHelp&&operation?.issue&&operation.issue!=='GAUSSDB_SLOT_CREATE_CANDIDATE_AVAILABLE')renderGaussFieldHelp('slot');
}
function gaussHelpCode(id,statement,reset){
 const code=$(id);
 if(reset||code.textContent!==statement){
  code.textContent=statement;
  code.closest('.gauss-cn-command').querySelector('output').textContent='';
 }
}
function renderGaussFieldHelp(field=$('gauss-field-help').dataset.field){
 const panel=$('gauss-field-help'),cn=!$('gauss-cs-port').hidden;
 const position=cn?'gaussStartCsn':'pgStartLsn';
 const fields={
  slot:['pgStartSlot',cn?'gaussFieldCnSlot':'gaussFieldLsnSlot',cn?'gauss-cn-slot-sql':'gauss-lsn-guide-sql'],
  position:[position,cn?'gaussFieldCsn':'gaussLsnGuideHelp',cn?'gauss-cn-dn-slot-sql':'gauss-lsn-guide-sql',
   cn?'gaussCnGuidePermission':'gaussFieldLsnMissing'],
  port:['gaussReplicationPort','gaussCnGuidePortHelp','gauss-cn-port-sql','gaussCnGuideWorker']
 };
 if($('gauss-source-profile').hidden||$('gauss-incremental-fields').hidden||field==='port'&&!cn)field=null;
 const label=key=>t('gaussFieldHowTo').replace('{field}',t(key));
 for(const button of gaussFieldHelpButtons){
  const key=button.dataset.gaussFieldHelp;
  button.setAttribute('aria-expanded',String(key===field));
  button.setAttribute('aria-label',label(fields[key][0]));
 }
 panel.hidden=!field;
 if(!field){delete panel.dataset.field;return;}
 const [title,body,query,extra]=fields[field];
 const fieldChanged=panel.dataset.field!==field;
 gaussHelpCode('gauss-field-help-sql',$(query).textContent,fieldChanged);
 panel.dataset.field=field;
 $('gauss-field-help-title').textContent=label(title);
 $('gauss-field-help-text').textContent=t(body);
 const create=$('gauss-field-help-slot-create');
 create.hidden=$('gauss-field-help-slot-query').hidden=field!=='slot';
 if(field==='slot'){
  const operation=window.RivomeshConnections?.wizardGaussProvision();
  const name=operation?.issue?operation.slot:cn?'rm_task_csn':'rm_task_lsn';
  const sql="SELECT * FROM pg_catalog.pg_create_logical_replication_slot(\n  '"+name+"', 'mppdb_decoding', "+(cn?1:0)+"\n);";
  gaussHelpCode('gauss-field-help-slot-create-sql',sql,fieldChanged);
  const selected=$('gauss-slot-input').value.trim();
  const checkName=operation?.issue?name:/^[a-z_][a-z0-9_]{0,62}$/.test(selected)?selected:name;
  const check=cn?gaussDnSlotSql(checkName):$('gauss-lsn-guide-sql').textContent.replace('ORDER BY slot_name;', "  AND slot_name = '"+checkName+"';");
  $('gauss-field-help-slot-check-title').textContent=t(cn?'gaussFieldCheckCsn':'gaussFieldCheckLsn');
  gaussHelpCode('gauss-field-help-slot-check-sql',check,fieldChanged);
  $('gauss-field-help-slot-create-text').textContent=t(cn?'gaussFieldCreateCnSlot':'gaussFieldCreateLsnSlot').replace('{slot}',name);
 }
 const note=$('gauss-field-help-note');
 note.hidden=!extra;
 note.textContent=extra?t(extra):'';
 (field==='port'?$('gauss-cs-port'):$('gauss-position-fields')).after(panel);
}
function installGaussCnCopies(){
 for(const group of document.querySelectorAll('#gauss-cn-guide .gauss-cn-command,#gauss-lsn-guide .gauss-cn-command,#gauss-field-help .gauss-cn-command')){
  const command=group.querySelector('code');
  const actions=text('div','','gauss-cn-command-actions');
  const button=text('button','','quiet');
  button.type='button';button.dataset.i18n='gaussCnGuideCopy';
  const result=text('output','','subtle');
  result.setAttribute('aria-live','polite');
  button.onclick=async()=>{
   try{
    await navigator.clipboard.writeText(command.textContent);
    result.textContent=t('gaussCnGuideCopied');
   }catch{
    result.textContent=t('gaussCnGuideCopyFailed');
   }
  };
  actions.append(button,result);
  group.append(actions);
 }
}

function applyGaussSlot(edited=false){
 const f=$('create-form').elements;
 const lsn=f.gaussStartLsn;
 const probe=window.RivomeshConnections?.wizardGaussSource();
 const slot=probe?.slots?.find(entry=>entry.name===f.gaussStartSlot.value.trim());
 if(edited||!lsn.value||(!probe?.loading&&!probe?.error&&lsn.value===lsn.dataset.autoPosition)){
  const position=slot?.csn||slot?.lsn||'';
  if(edited||lsn.value!==position)f.gaussDedicatedSlot.checked=false;
  lsn.value=position;
  lsn.dataset.autoPosition=position;
 }
 updateGaussSlotStatus(f);
 renderGaussProvision();
 if($('gauss-field-help').dataset.field==='slot')renderGaussFieldHelp();
 if(!$('gauss-cn-guide').hidden)updateGaussCnGuide(f);
}
const messageSourceCatalog={IBM_MQ:['ibmmq','ibmMqSourceRequirements'],EMQX:['emqx','emqxSourceRequirements'],KAFKA:['kafka','kafkaSourceRequirements'],REDIS_STREAMS:['redis','redisSourceRequirements'],
 PULSAR:['pulsar','pulsarSourceRequirements'],NATS_JETSTREAM:['jetstream','natsSourceRequirements'],
 RABBITMQ_QUEUE:['rabbitmq','rabbitQueueSourceRequirements'],RABBITMQ_STREAM:['rabbitmq','rabbitStreamSourceRequirements'],
 ROCKETMQ:['rocketmq','rocketSourceRequirements'],ACTIVEMQ_ARTEMIS:['artemis','artemisSourceRequirements'],
 ACTIVEMQ_CLASSIC:['classic','classicSourceRequirements']};
function messageSource(type=wizardSource()){return Object.hasOwn(messageSourceCatalog,type);}
function oracleTables(){return $('create-form').elements.oracleTables.value.split(/[,\n]/).map(name=>name.trim()).filter(Boolean);}
function sqlServerTables(){return $('create-form').elements.sqlServerTables.value.split(/[,\n]/).map(name=>name.trim()).filter(Boolean);}
Object.assign(messages.zh,{kingbaseSnapshotRequirements:'使用 PG 兼容模式、UTF8 和原生金仓 JDBC 连接，仅全量同步。',
 dmSnapshotRequirements:'使用达梦原生模式、UTF8 和原生 JDBC 连接，仅全量同步。'});
Object.assign(messages.en,{kingbaseSnapshotRequirements:'Use PG compatibility mode, UTF8 and a native KingbaseES JDBC connection for full loads.',
 dmSnapshotRequirements:'Use native DM mode, UTF8 and a native JDBC connection for full loads.'});
for(const product of ['KINGBASE','DM']){
 const hints={
  CONFIGURATION_INVALID:['核对源端连接、数据库和集群标识。','Check the source connection, database and cluster ID.'],
  SNAPSHOT_ONLY:['请将所有目标的同步模式设为「仅全量」。','Set every destination to Snapshot only.'],
  DATABASE_CHANGED:['源端连接实际访问的数据库与任务选择不一致。请核对连接地址和数据库。','The source endpoint opened a different database. Check the connection address and database selection.'],
  IDENTITY_UNAVAILABLE:['请 DBA 核对源端账号读取实例身份目录的权限。','Ask the DBA to verify that the source account can read the instance identity catalog.'],
  TABLE_SCOPE_UNAVAILABLE:['请核对所选 Schema、表名和源端账号的读取权限。','Check the selected schemas, table names and the source account’s read privileges.'],
  TABLE_PROFILE_UNSUPPORTED:['请选择支持的普通表。分区表、临时表和外部表需另行验证。','Select supported regular tables. Partitioned, temporary and foreign tables require separate qualification.'],
  COLUMN_TYPE_UNSUPPORTED:['检查源表字段类型，重新选择支持的表。','Review the source column types and select supported tables.'],
  TIMESTAMP_PRECISION_UNSUPPORTED:['源表时间字段的精度超过 6 位。请检查字段定义。','A source time column exceeds six fractional digits. Check the column definition.']
 };
 hints.IDENTITY_CHANGED=hints.POSITION_CHANGED=['源端实例身份已经变化。请运维核对原数据库与同步日志后再恢复。','The source instance identity changed. Ask operations to check the original database and journal before resuming.'];
 for(const [code,[zh,en]] of Object.entries(hints)){
  messages.zh[product+'_SOURCE_'+code]=zh;messages.en[product+'_SOURCE_'+code]=en;
 }
}
function sourceDatabases(){
 const f=$('create-form').elements,type=wizardSource();
 if(messageSource(type))return [messageSourceCatalog[type][0]];
 if(type==='REDIS')return ['redis'];
 if(type==='ORACLE'||type==='SQLSERVER')return [...new Set((type==='ORACLE'?oracleTables():sqlServerTables()).map(table=>table.split('.')[0]))];
 return (catalogSnapshotProduct(type)?f.catalogSourceDatabases:['POSTGRESQL','OPENGAUSS','GAUSSDB','IBM_DB2','KINGBASE','DM','GBASE_8C','GBASE_8S','GREENPLUM','CLOUDBERRY','SAP_HANA'].includes(type)?f.pgSchemas:f.sourceDatabase).value.split(',').map(name=>name.trim()).filter(Boolean);
}
function clearDraft(){window.RivomeshConnections?.endWizard();renderGaussFieldHelp(null);$('create-form').reset();$('extra-targets').replaceChildren();$('first-extra-mappings').replaceChildren();$('primary-messaging').replaceChildren();$('primary-table-routes').replaceChildren();$('primary-table-routes').open=false;}
function sourceMode(){
 const f=$('create-form').elements;
 const select=f.sourceType;
 const providers=window.RivomeshConnections?.providedFileProducts()||[];
 for(const option of [...select.options])if(option.dataset.fileProvider&&!providers.some(row=>row.id===option.value))option.remove();
 for(const row of providers){
  if([...select.options].some(option=>option.value===row.id))continue;
  const option=text('option',row.fileConnector.name);
  option.value=row.id;option.dataset.fileProvider='true';select.append(option);
 }
 for(const option of select.options){
  option.disabled=option.value!=='MYSQL'&&!capabilities.some(entry=>entry.role==='SOURCE'&&entry.id===option.value&&['AVAILABLE','VERIFIED','EXPERIMENTAL','PARTIALLY_VERIFIED'].includes(entry.status));
 }
 if(!f.sourceType.value||f.sourceType.selectedOptions[0]?.disabled)f.sourceType.value='MYSQL';
 window.RivomeshConnections?.decorateProduct(f.sourceType,{rabbitProfiles:true});
 const type=wizardSource();
 if(type==='MYSQL')f.clusterId.removeAttribute('pattern');
 else f.clusterId.pattern='[A-Za-z0-9][A-Za-z0-9._-]{0,127}';
 document.querySelectorAll('[data-wizard-source]').forEach(section=>{
  const active=section.dataset.wizardSource===type||section.dataset.wizardSource==='CATALOG_SNAPSHOT'&&catalogSnapshotProduct(type)||['OPENGAUSS','GAUSSDB','IBM_DB2','KINGBASE','DM','GBASE_8C','GBASE_8S','GREENPLUM','CLOUDBERRY','SAP_HANA'].includes(type)&&section.dataset.wizardSource==='POSTGRESQL';
  section.classList.toggle('hidden',!active);
  section.querySelectorAll('input,textarea,select').forEach(input=>input.disabled=!active);
 });
 for(const section of document.querySelectorAll('[data-postgres-only]')){
  section.hidden=type!=='POSTGRESQL';
  section.querySelectorAll('input').forEach(input=>input.disabled=type!=='POSTGRESQL');
 }
 f.catalogSourceUrl.placeholder=defaultUrl(type);
 const addressCaption=f.catalogSourceUrl.closest('label').querySelector('span');
 addressCaption.dataset.i18n=providedFile(type)?'mountedFileEndpoint':type==='HBASE'?'hbaseRestEndpoint':type==='OPENSEARCH'?'openSearchEndpoint':type==='QDRANT'?'qdrantEndpoint':type==='PARQUET'?'parquetEndpoint':'sourceJdbc';
 addressCaption.textContent=t(addressCaption.dataset.i18n);
 gaussSourceFields();
 const gaussMode=wizardGaussMode();
 for(const field of [f.pgPublication,f.pgSlotPrefix]){
  field.disabled=!['POSTGRESQL','OPENGAUSS'].includes(type);
  field.closest('label').hidden=field.disabled;
 }
 const databaseLabel=$('wizard-pg-database-label');
 databaseLabel.dataset.i18n=type==='IBM_DB2'?'db2Database':type==='GAUSSDB'?'gaussDbDatabase':type==='OPENGAUSS'?'openGaussDatabase':type==='SAP_HANA'?'hanaSourceDatabase':['GBASE_8C','GBASE_8S'].includes(type)?'wizardSourceDatabase':'pgDatabase';
 databaseLabel.textContent=t(databaseLabel.dataset.i18n);
 f.pgUrl.placeholder=['IBM_DB2','KINGBASE','DM','SAP_HANA'].includes(type)?defaultUrl(type):'jdbc:postgresql://source:5432/business';
 const group=type==='MYSQL'&&f.mysqlTopology.value==='GROUP_REPLICATION';
 f.mysqlGroupNodes.disabled=!group;
 f.mysqlGroupNodes.parentElement.classList.toggle('hidden',!group);
 for(const field of [f.sourceHost,f.sourcePort]){
  field.parentElement.classList.toggle('hidden',type!=='MYSQL'||group);
  field.disabled=type!=='MYSQL'||group;
 }
 kafkaSourceCredentials(f);
 const requirements=$('source-requirements');
 $('wizard-message-review').hidden=!messageSource(type);
 requirements.dataset.i18n=(providedFile(type)?'mountedFileSourceHelp':catalogSnapshotProduct(type)?type==='PERCONA_SERVER'?'perconaSourceRequirements':type==='MONGODB'?'mongoSourceRequirements':type==='HBASE'?'hbaseSourceRequirements':type==='OPENSEARCH'?'openSearchSourceRequirements':type==='QDRANT'?'qdrantSourceRequirements':type==='APACHE_AGE'?'ageSourceRequirements':type==='PARQUET'?'parquetSourceRequirements':'catalogSnapshotRequirements':messageSourceCatalog[type]?.[1])||({POSTGRESQL:'pgSourceRequirements',OPENGAUSS:'openGaussSourceRequirements',GAUSSDB:({CENTRALIZED_B:'gaussCentralizedIncrementalHelp',CENTRALIZED_B_FULL:'gaussCentralizedFullHelp',CN_FULL:'gaussCnFullHelp',CN_INCREMENTAL:'gaussCnIncrementalHelp',DISTRIBUTED:'gaussDistributedIncrementalHelp'})[gaussMode]||'gaussDbSourceRequirements',IBM_DB2:'db2SourceRequirements',REDIS:'redisKeySourceRequirements',KINGBASE:'kingbaseSnapshotRequirements',DM:'dmSnapshotRequirements',SAP_HANA:'hanaSnapshotRequirements',ORACLE:'oracleSourceRequirements',SQLSERVER:'sqlServerSourceRequirements'}[type]||'mysqlSourceRequirements');
 requirements.textContent=t(requirements.dataset.i18n);
}
function wizardMode(){
 sourceMode();
 targetMode();
 document.querySelectorAll('#extra-targets .target-settings').forEach(card=>targetMode(card));
 journalMode();
 window.RivomeshConnections?.syncWizard();
}
function journalMode(){
 const f=$('create-form').elements,external=f.journalMode.value==='EXTERNAL';
 $('external-journal').classList.toggle('hidden',!external);
 for(const input of [f.journalProduct,f.journalUrl,f.journalNamespace])input.disabled=!external;
 window.RivomeshConnections?.syncWizard();
 updateAutomaticFailover();
}
$('create-form').elements.journalProduct.onchange=()=>{
 $('create-form').elements.journalNamespace.value='sync_log';
 window.RivomeshConnections?.syncWizard();
};
function gaussDdlPolicyAvailable(){
 const fields=$('create-form').elements;
 return wizardGaussMode()==='CENTRALIZED_B_FULL'&&fields.targetType.value==='POSTGRESQL'
  &&fields.journalMode.value==='LOCAL'&&!$('extra-targets').childElementCount;
}
function updateGaussDdlPolicy(){
 const available=gaussDdlPolicyAvailable();
 $('gauss-ddl-policy-fields').hidden=!available;
 $('create-form').elements.gaussDdlPolicy.disabled=!available;
}
function automaticFailoverAvailable(){
 const form=$('create-form').elements;
 return Boolean(session?.ratisTaskCommands)&&wizardSource()==='MYSQL'&&form.journalMode.value==='LOCAL'
  &&form.targetType.value==='POSTGRESQL'&&form.syncMode.value==='SNAPSHOT_AND_INCREMENTAL'
  &&Array.from(document.querySelectorAll('#extra-targets .target-settings')).every(card=>
   card.querySelector('[data-field=product]').value==='POSTGRESQL'
    &&card.querySelector('[data-field=syncMode]').value==='SNAPSHOT_AND_INCREMENTAL');
}
function updateAutomaticFailover(){
 updateGaussDdlPolicy();
 const available=automaticFailoverAvailable(),field=$('create-form').elements.automaticFailover;
 $('automatic-failover-options').classList.toggle('hidden',!available);
 field.disabled=!available;
 if(!available)field.checked=false;
}
function makeInput(label,field,value,type='text'){const box=text('label'),span=text('span',t(label));span.dataset.i18n=label;const input=document.createElement('input');input.dataset.field=field;input.value=value||'';input.type=type;input.required=type!=='password';if(type==='password')input.autocomplete='new-password';box.append(span,input);return box;}
const routeFields={sourceDatabase:'tableRoutingSource',sourceTable:'tableRoutingTable',
 targetNamespace:'tableRoutingNamespace',targetTable:'tableRoutingDestination'};
function configureTableRoutes(root,product){
 const supported=!messageSource()&&['POSTGRESQL','GAUSS','OPENGAUSS','GAUSSDB','KINGBASE','MYSQL',...mysqlVariantProducts,'OCEANBASE','GBASE_8C','GBASE_8A','GBASE_8S','DM','ORACLE','SQLSERVER','CLICKHOUSE','DORIS','HIVE'].includes(product);
 root.classList.toggle('hidden',!supported);
 const sharding=product==='POSTGRESQL'&&wizardSource()==='MYSQL';
 if(supported&&!root.children.length){
  const summary=text('summary',t('tableRouting'));summary.dataset.i18n='tableRouting';
  const mode=makeInput('explicitTablesOnly','explicitTablesOnly','','checkbox');
  mode.querySelector('input').required=false;
  const list=text('div');list.dataset.tableRouteList='';
  const add=text('button',t('addTableRoute'),'quiet');add.type='button';add.dataset.i18n='addTableRoute';
  add.onclick=()=>{
   const row=text('div','','form-grid table-route-row');
   row.dataset.tableRoute='';
   for(const [key,label] of Object.entries(routeFields))row.append(makeInput(label,key,key==='sourceDatabase'?sourceDatabases()[0]:''));
   const shardSettings=text('details','','hash-shard-settings');
   shardSettings.dataset.hashShard='';
   const summary=text('summary',t('hashShardOptions'));
   summary.dataset.i18n='hashShardOptions';
   const shardFields=text('div','','form-grid');
   for(const [key,label,type] of [['shardKey','hashShardKey','text'],['shardCount','hashShardCount','number'],['shardSchemas','hashShardSchemas','text'],['shardBucket','hashShardBucket','number']]){
    const field=makeInput(label,key,'',type),input=field.querySelector('input');
    input.required=false;
    if(type==='number'){input.min=key==='shardBucket'?'0':'2';input.max=key==='shardBucket'?'31':'32';input.step='1';}
    shardFields.append(field);
   }
   shardSettings.append(summary,shardFields);
   const remove=text('button',t('removeTableRoute'),'quiet');remove.type='button';remove.dataset.i18n='removeTableRoute';
   remove.onclick=()=>row.remove();
   row.append(remove,shardSettings);list.append(row);
   configureTableRoutes(root,root.dataset.product);
   row.querySelector('[data-field=sourceTable]').focus();
  };
  root.append(summary,mode,list,add);
 }
 root.dataset.product=product;
 for(const input of root.querySelectorAll('input,button'))input.disabled=!supported;
 for(const input of root.querySelectorAll('[data-field=targetNamespace]')){
  input.disabled=!supported||product==='GBASE_8S';
  input.parentElement.classList.toggle('hidden',product==='GBASE_8S');
 }
 for(const field of root.querySelectorAll('[data-hash-shard]')){
  field.classList.toggle('hidden',!sharding);
  for(const input of field.querySelectorAll('input'))input.disabled=!sharding;
 }
 for(const row of root.querySelectorAll('[data-table-route]'))window.RivomeshConnections?.syncWizardRouteChooser(row);
}
function tableRoutesFromForm(root,mappings){
 if(root.classList.contains('hidden'))return {};
 const tableRoutes=[...root.querySelectorAll('[data-table-route]')].map(row=>{
  const rule=Object.fromEntries(Object.keys(routeFields).map(key=>[key,row.querySelector('[data-field='+key+']').value.trim()]));
  if(root.dataset.product==='GBASE_8S')rule.targetNamespace=mappings[rule.sourceDatabase];
  const key=row.querySelector('[data-field=shardKey]'),count=row.querySelector('[data-field=shardCount]');
  if(!key.disabled&&key.value.trim()){
   rule.shardKey=key.value.trim();rule.shardCount=Number(count.value);
   const schemas=row.querySelector('[data-field=shardSchemas]').value.trim();
   if(schemas)rule.shardSchemas=schemas.split(',').map(schema=>schema.trim());
   const bucket=row.querySelector('[data-field=shardBucket]').value;
   if(bucket!=='')rule.shardBucket=Number(bucket);
  }
  return rule;
 });
 if(!tableRoutes.length)return {};
 return {tableRoutes,explicitTablesOnly:root.querySelector('[data-field=explicitTablesOnly]').checked};
}
function tableRoutesValid(){
 for(const root of $('step-1').querySelectorAll('.table-routes:not(.hidden)')){
  const mode=root.querySelector('[data-field=explicitTablesOnly]');
  mode.setCustomValidity(mode.checked&&!root.querySelector('[data-table-route]')?t('TABLE_ROUTES_REQUIRED'):'');
  for(const row of root.querySelectorAll('[data-table-route]')){
   const source=row.querySelector('[data-field=sourceDatabase]');
   source.setCustomValidity(sourceDatabases().includes(source.value.trim())?'':t('TABLE_ROUTE_SOURCE_INVALID'));
   const key=row.querySelector('[data-field=shardKey]'),count=row.querySelector('[data-field=shardCount]');
   key.setCustomValidity(!key.disabled&&Boolean(key.value.trim())!==Boolean(count.value)?t('hashShardInvalid'):'');
   const schemas=row.querySelector('[data-field=shardSchemas]'),names=schemas.value.trim()?schemas.value.split(',').map(name=>name.trim()):[];
   schemas.setCustomValidity(!schemas.disabled&&names.length&&(names.length!==Number(count.value)||names.some(name=>!name))
     ?t('hashShardSchemasInvalid'):'');
   const bucket=row.querySelector('[data-field=shardBucket]');
   bucket.setCustomValidity(!bucket.disabled&&bucket.value!==''&&(!key.value.trim()||Number(bucket.value)>=Number(count.value)||names.length)
     ?t('hashShardBucketInvalid'):'');
  }
  for(const field of root.querySelectorAll('input'))if(!field.checkValidity()){
   root.open=true;
   const settings=field.closest('details[data-hash-shard]');
   if(settings)settings.open=true;
   field.reportValidity();return false;
  }
 }
 return true;
}
const databaseMappingProducts=new Set(['MYSQL',...mysqlVariantProducts,'OCEANBASE','CLICKHOUSE','DORIS','HIVE','GBASE_8A','GBASE_8S','STARROCKS','MONGODB']);
function targetNamespaceCaption(product){
 if(providedFile(product))return 'mountedFileTargetPrefix';
 if(product==='REDIS')return 'redisTargetPrefix';
 if(product==='OPENSEARCH')return 'openSearchTargetPrefix';
 if(product==='QDRANT')return 'qdrantTargetPrefix';
 if(product==='APACHE_AGE')return 'ageTargetGraph';
 if(product==='PARQUET')return 'parquetTargetPrefix';
 if(messagingProduct(product))return 'targetMappingMessage';
 return databaseMappingProducts.has(product)?'targetMappingDatabase':'targetMappingSchema';
}
function mappingRows(root,databases,product,values=new Map([...root.querySelectorAll('input')]
 .map(input=>[input.dataset.database,input.value]))){
 root.replaceChildren();
 const key=targetNamespaceCaption(product);
 for(const database of databases){
  const box=text('label','','wizard-target-mapping');
  const caption=text('span',t(key),'sr-only'),source=text('span',database,'wizard-mapping-source');
  caption.dataset.wizardTargetNamespace='';caption.dataset.i18n=key;
  const input=document.createElement('input');
  input.required=true;input.dataset.database=database;input.value=values.get(database)||'';
  box.append(source,caption,input);root.append(box);
 }
}
function mappingFields(){
 const primary=$('create-form').elements.targetSchema;
 const dbs=sourceDatabases(),product=$('create-form').elements.targetType.value;
 const first=$('primary-map-source'),extra=$('first-extra-mappings');
 const values=new Map([...extra.querySelectorAll('input')].map(input=>[input.dataset.database,input.value]));
 if(primary.dataset.database){
  values.set(primary.dataset.database,primary.value);
  primary.value=values.get(dbs[0])||'';
 }
 primary.dataset.database=dbs[0]||'';
 first.textContent=dbs[0]||'';
 mappingRows(extra,dbs.slice(1),product,values);
 for(const card of $('extra-targets').querySelectorAll('.target-settings'))
  mappingRows(card.querySelector('.mapping-fields'),dbs,card.querySelector('[data-field=product]').value);
}
function defaultUrl(product){if(providedFile(product))return providedFile(product).endpointExample;if(providedAnalytical(product)?.engine==='CLICKHOUSE')return 'http://db.example:8123';if(providedJdbc(product))return 'jdbc:postgresql://db.example:5432/app';if(product==='PARQUET')return 'parquet://local/documents';if(product==='APACHE_AGE')return 'jdbc:postgresql://age.example:5432/graphs';if(product==='QDRANT')return 'https://qdrant.example:6333';if(product==='OPENSEARCH')return 'https://opensearch.example:9200';if(product==='SAP_HANA')return 'jdbc:sap://hana.example:30015';if(product==='HBASE')return 'https://hbase-rest.example:8080';if(product==='REDIS')return 'redis://127.0.0.1:6379/0';if(product==='MONGODB')return 'mongodb://127.0.0.1:27017/application?authSource=admin';if(product==='STARROCKS')return 'jdbc:mysql://127.0.0.1:9030/warehouse';if(['GREENPLUM','CLOUDBERRY'].includes(product))return 'jdbc:postgresql://127.0.0.1:5432/warehouse';if(mysqlVariantProducts.has(product))return 'jdbc:mysql://'+({MARIADB:'mariadb',TIDB:'tidb',PERCONA_SERVER:'percona',POLARDB:'polardb'}[product])+'.example:'+(product==='TIDB'?4000:3306)+'/';if(product==='IBM_DB2')return 'jdbc:db2://db2.example:50000/APPDB';if(product==='IBM_MQ')return 'ibmmq://broker.example:1414/QM1/APP.SVRCONN';if(product==='EMQX')return 'mqtts://broker.example:8883';if(product==='GBASE_8A')return 'jdbc:gbase://127.0.0.1:5258/warehouse';if(product==='ORACLE')return 'jdbc:oracle:thin:@//127.0.0.1:1521/FREEPDB1';if(product==='SQLSERVER')return 'jdbc:sqlserver://127.0.0.1:1433;databaseName=warehouse;encrypt=true';if(product==='GBASE_8S')return 'jdbc:gbasedbt-sqli://127.0.0.1:9088/rivosync:GBASEDBTSERVER=gbase01;DB_LOCALE=zh_CN.utf8;CLIENT_LOCALE=zh_CN.utf8;DELIMIDENT=Y';if(product==='GBASE_8C')return 'jdbc:gbase8c://127.0.0.1:5432/postgres?connectTimeout=10&socketTimeout=30';if(product==='DM')return 'jdbc:dm://127.0.0.1:5236?connectTimeout=5000&socketTimeout=30000';if(product==='KINGBASE')return 'jdbc:kingbase8://127.0.0.1:54321/test?connectTimeout=10&socketTimeout=30';if(product==='HIVE')return 'jdbc:hive2://127.0.0.1:10000/default';if(product==='OCEANBASE')return 'jdbc:mysql://127.0.0.1:2881/?useSSL=false&connectTimeout=5000&socketTimeout=30000';if(product==='DORIS')return 'jdbc:mysql://127.0.0.1:9030/?useSSL=false&connectTimeout=5000&socketTimeout=30000';if(product==='ACTIVEMQ_CLASSIC')return 'activemq://127.0.0.1:61616';if(product==='CLICKHOUSE')return 'http://127.0.0.1:8123';if(product==='ACTIVEMQ_ARTEMIS')return 'artemis://127.0.0.1:61616';if(product==='ROCKETMQ')return 'rocketmq://127.0.0.1:9876';if(product==='PULSAR')return 'pulsar://127.0.0.1:6650';if(product==='REDIS_STREAMS')return 'redis://127.0.0.1:6379/0';if(product==='KAFKA')return 'kafka://127.0.0.1:9092';if(product==='RABBITMQ')return 'amqp://127.0.0.1:5672';if(product==='RABBITMQ_STREAM')return 'rabbitmq-stream://127.0.0.1:5552/%2F';if(product==='NATS_JETSTREAM')return 'nats://127.0.0.1:4222';return product==='MYSQL'?'jdbc:mysql://127.0.0.1:3306/?useSSL=false&allowPublicKeyRetrieval=true&connectTimeout=10000&socketTimeout=30000':product==='POSTGRESQL'?'jdbc:postgresql://127.0.0.1:5432/business?connectTimeout=10&socketTimeout=30':'jdbc:postgresql://127.0.0.1:8000/gaussdb?prepareThreshold=0&connectTimeout=10&socketTimeout=30';}
function addTarget(){
 const card=text('section','','target-settings'),header=text('header');
 const remove=text('button',t('removeTarget'),'quiet');
 remove.type='button';remove.dataset.i18n='removeTarget';
 const number=++extraTargetCounter;
 header.append(text('h3',t('targetInstance')+' '+number),remove);
 remove.onclick=()=>{card.remove();updateAutomaticFailover();};
 const id=document.createElement('input');
 id.type='hidden';id.dataset.field='id';id.value='target-'+number;
 const typeLabel=text('label'),caption=text('span',t('targetType')),select=document.createElement('select');
 caption.dataset.i18n='targetType';select.dataset.field='product';
 for(const product of ['POSTGRESQL','OPENGAUSS','GAUSSDB','MYSQL',...mysqlVariantProducts,'ORACLE','SQLSERVER','OCEANBASE','GBASE_8A','GBASE_8C',...mppTargets,
  'GBASE_8S','KINGBASE','DM','IBM_DB2','EMQX','IBM_MQ','RABBITMQ','RABBITMQ_STREAM','NATS_JETSTREAM','KAFKA','REDIS_STREAMS',
  'PULSAR','ROCKETMQ','ACTIVEMQ_ARTEMIS','ACTIVEMQ_CLASSIC','CLICKHOUSE','DORIS','HIVE','STARROCKS','MONGODB','REDIS','OPENSEARCH','QDRANT','APACHE_AGE','PARQUET']){
  const option=text('option',window.RivomeshConnections?.productLabel(product)||product);
  option.value=product;select.append(option);
 }
 typeLabel.append(caption,select);
 const slot=text('div','','wizard-target-slot'),picker=text('div','','wizard-target-picker-grid');
 picker.append(typeLabel,slot);
 const reset=text('p','','subtle');
 reset.dataset.targetChange='';reset.hidden=true;reset.setAttribute('role','status');
 card.append(header,id,picker,reset,makeInput('jdbcUrl','url',defaultUrl('POSTGRESQL')));
 select.onchange=()=>{
  card.querySelector('[data-field=url]').value=defaultUrl(select.value);
  targetMode(card);window.RivomeshConnections?.syncWizard();
 };
 const mappings=text('div','','mapping-fields');
 const mappingGroup=text('section','','wizard-target-mappings'),mappingHeading=text('h3',t('targetMappingsHeading'));
 mappingHeading.dataset.i18n='targetMappingsHeading';
 const mappingColumns=$('primary-mappings-heading').nextElementSibling.cloneNode(true);
 mappingGroup.append(mappingHeading,mappingColumns,mappings);
 mappingRows(mappings,sourceDatabases(),select.value);
 const fields=text('div','','form-grid wizard-target-fields'),
  unique=makeSelect('uniqueIndexPolicy','uniquePolicy',['DOWNGRADE_BUSINESS','PRESERVE']);
 fields.append(makeInput('metadataSchema','metadataSchema','sync_meta'),
  makeSelect('syncMode','syncMode',['SNAPSHOT_AND_INCREMENTAL','SNAPSHOT_ONLY','INCREMENTAL_ONLY']),
  makeSelect('businessStructurePolicy','businessStructurePolicy',['CREATE_IF_MISSING','USE_EXISTING']));
 const indexPolicy=text('details','','wizard-target-index-policy'),summary=text('summary',t('uniqueIndexPolicy'));
 summary.dataset.i18n='uniqueIndexPolicy';
 unique.firstElementChild.classList.add('sr-only');
 indexPolicy.append(summary,unique);
 card.append(mappingGroup,fields,indexPolicy,text('div','','messaging-settings hidden'),text('details','','table-routes hidden'));
 $('extra-targets').append(card);
 targetMode(card);window.RivomeshConnections?.syncWizard();updateAutomaticFailover();
}
Object.assign(messages.zh,{targetSchema:'目标 schema / database / 消息命名空间',jdbcUrl:'连接地址 / JDBC URL',kafkaSecurity:'Kafka 连接认证',kafkaMechanism:'Kafka SASL 机制',messageTopic:'Kafka 专用 Topic',messageStream:'持久 Stream 名称',messageToken:'NATS 访问令牌（可选）',messageReplicas:'Broker 副本数',messageMaxKiB:'单条消息上限（KiB）',messageHelp:'消息目标使用确认后至少一次投递。消费者必须按事件 ID 去重，按事务边界与计数重组；暂停不能撤回在途消息。',previewScope:'数据库迁移与同步',RABBIT_UNROUTABLE:'RabbitMQ 未找到路由队列，投递已暂停。检查队列后恢复此目标。',BROKER_AUTHENTICATION_REJECTED:'Broker 拒绝认证，请检查凭据。',JETSTREAM_CONFIGURATION_REQUIRES_PLAN:'JetStream 所有权、持久化或保留策略不符，需要调整配置。'});
Object.assign(messages.en,{targetSchema:'Target schema / database / message namespace',jdbcUrl:'Connection / JDBC URL',kafkaSecurity:'Kafka security protocol',kafkaMechanism:'Kafka SASL mechanism',messageTopic:'Dedicated Kafka topic',messageStream:'Durable stream name',messageToken:'NATS token (optional)',messageReplicas:'Broker replicas',messageMaxKiB:'Maximum message size (KiB)',messageHelp:'Confirmed at-least-once events. Consumers must deduplicate event IDs and assemble transaction boundaries/counts. Pause cannot retract in-flight messages.',previewScope:'Database migration and synchronization',RABBIT_UNROUTABLE:'RabbitMQ returned an unroutable publication. Repair the queue and resume this target.',BROKER_AUTHENTICATION_REJECTED:'Broker authentication was rejected. Check credentials.',JETSTREAM_CONFIGURATION_REQUIRES_PLAN:'JetStream ownership, persistence or retention differs; review its configuration.'});
function makeSelect(label,field,values){const box=text('label'),span=text('span',t(label)),select=document.createElement('select');span.dataset.i18n=label;select.dataset.field=field;values.forEach(value=>{const option=text('option',value);option.value=value;select.append(option);});box.append(span,select);return box;}
function providedMessage(product){const profile=window.RivomeshConnections?.messageConnector(product);return profile?.external&&profile.available?profile:null;}
function providedJdbc(product){const profile=window.RivomeshConnections?.jdbcConnector(product);return profile?.external&&profile.available?profile:null;}
function providedAnalytical(product){const profile=window.RivomeshConnections?.analyticalConnector(product);return profile?.external&&profile.available?profile:null;}
function providedFile(product){const profile=window.RivomeshConnections?.fileConnector(product);return profile?.external&&profile.available?profile:null;}
function messagingProduct(product){return Boolean(providedMessage(product))||['EMQX','IBM_MQ','RABBITMQ','RABBITMQ_STREAM','NATS_JETSTREAM','KAFKA','REDIS_STREAMS','PULSAR','ROCKETMQ','ACTIVEMQ_ARTEMIS','ACTIVEMQ_CLASSIC'].includes(product);}
function rocketControllers(input){
 const inputValue=input.value.trim();
 return inputValue?inputValue.split(',').map(endpoint=>endpoint.trim()):[];
}
function refreshRocketControllers(root){
 const input=root.querySelector('[data-field=rocketmqControllerEndpoints]'),copies=root.querySelector('[data-field=replicas]');
 const endpoints=rocketControllers(input);
 const valid=endpoints.length<=5&&new Set(endpoints).size===endpoints.length&&endpoints.every(endpoint=>{
  if(endpoint.length>384||!/^[!-~]+$/.test(endpoint))return false;
  try{const url=new URL(endpoint);return url.protocol==='rocketmq:'&&Boolean(url.hostname)&&Number(url.port)>0&&!url.username&&!url.password&&!url.pathname&&!url.search&&!url.hash;}
  catch{ return false; }
 });
 input.setCustomValidity(valid?'':t('ROCKETMQ_CONTROLLER_ENDPOINTS_INVALID'));
 copies.min=copies.max=copies.value=endpoints.length?'2':'1';
}
function messageSettings(root,product){const value=name=>root.querySelector('[data-field='+name+']').value;
 if(providedMessage(product))return {maxMessageBytes:Number(value('maxKiB'))*1024};
 const result={replicas:Number(value('replicas')),maxMessageBytes:Number(value('maxKiB'))*1024,autoCreate:wizardSource()!=='KAFKA'};if(product==='EMQX')Object.assign(result,{topic:value('topic').trim(),autoCreate:false,replicas:1});if(product==='IBM_MQ')Object.assign(result,{stream:value('stream').trim(),autoCreate:false,replicas:1});if(product==='NATS_JETSTREAM')Object.assign(result,{stream:value('stream').trim()});if(product==='REDIS_STREAMS')result.stream=value('stream').trim();if(product==='RABBITMQ_STREAM'){const partitions=value('superStreamPartitions');Object.assign(result,{stream:value('stream').trim(),autoCreate:false,replicas:1,...(partitions?{superStreamPartitions:Number(partitions)}:{})});}if(product==='PULSAR')Object.assign(result,{topic:value('topic').trim(),adminUrl:value('adminUrl').trim(),cluster:value('cluster').trim()});if(product==='ACTIVEMQ_CLASSIC')Object.assign(result,{stream:value('stream').trim(),broker:value('broker').trim(),adminUrl:value('adminUrl').trim()});if(product==='ACTIVEMQ_ARTEMIS')Object.assign(result,{stream:value('stream').trim(),broker:value('broker').trim()});if(product==='ROCKETMQ'){
 const endpoints=rocketControllers(root.querySelector('[data-field=rocketmqControllerEndpoints]'));
 Object.assign(result,{topic:value('topic').trim(),cluster:value('cluster').trim(),broker:value('broker').trim(),minimumRetentionHours:Number(value('minimumRetentionHours')),replicas:endpoints.length?2:1});
 if(endpoints.length)result.rocketmqControllerEndpoints=endpoints;
}if(product==='RABBITMQ'){
 result.queueType='quorum';
 if(root.querySelector('[data-field=rabbitReceiptStream]').checked)
  Object.assign(result,{rabbitReceiptStream:true,adminUrl:value('adminUrl').trim()});
}if(product==='PULSAR'&&value('listenerName').trim())result.listenerName=value('listenerName').trim();if(product==='KAFKA')Object.assign(result,{topic:value('topic').trim(),securityProtocol:value('securityProtocol'),saslMechanism:value('saslMechanism')});return result;}

const hiveBaselineFields={
 database:'hiveBaselineDatabase',table:'hiveBaselineTable',location:'hiveBaselineLocation',
 webHdfsOrigin:'hiveBaselineWebOrigin',namenodeCertificateSha256:'hiveBaselineCertificate',reader:'hiveBaselineReader',
 snapshotId:'hiveBaselineSnapshotId'
};

function hiveSettingsFromForm(root, baseline){
 const input=field=>root.querySelector('[data-field='+field+']');
 const settings={
  acknowledgeIndexOmission:input('hiveAcknowledgement').checked,
  queryTimeoutSeconds:Number(input('hiveTimeout').value),maxMessageBytes:Number(input('maxKiB').value)*1024
 };
 if(baseline){
  settings.hdfsBaseline=Object.fromEntries(Object.entries(hiveBaselineFields)
   .map(([key,field])=>[key,input(field).value.trim()]));
  settings.hdfsBaseline.snapshotId=Number(settings.hdfsBaseline.snapshotId);
  settings.hdfsBaseline.namenodeCertificateSha256=settings.hdfsBaseline.namenodeCertificateSha256.toLowerCase();
 }
 return settings;
}

function validateHiveBaselineFields(root, reservedNamespaces){
 const id=/^[A-Za-z_][A-Za-z0-9_]{0,127}$/, reader=/^[A-Za-z][A-Za-z0-9_-]{0,31}$/;
 const input=key=>root.querySelector('[data-field='+hiveBaselineFields[key]+']');
 const configured=key=>input(key).value.trim();
 const validate=(key,valid,message)=>input(key).setCustomValidity(valid?'':t(message));
 const database=configured('database'), location=configured('location'), origin=configured('webHdfsOrigin');
 const idValue=configured('snapshotId');
 validate('database',id.test(database)&&!reservedNamespaces.some(name=>name.toLowerCase()===database.toLowerCase()),'hiveBaselineDatabaseInvalid');
 validate('table',id.test(configured('table')),'hiveBaselineTableInvalid');
 validate('reader',reader.test(configured('reader')),'hiveBaselineReaderInvalid');
 validate('namenodeCertificateSha256',/^[a-f0-9]{64}$/i.test(configured('namenodeCertificateSha256')),'hiveBaselineCertificateInvalid');
 validate('snapshotId',/^[0-9]+$/.test(idValue)&&Number.isSafeInteger(Number(idValue)),'hiveBaselineSnapshotIdInvalid');
 const hdfs=/^hdfs:\/\/([^/?#@]+):([0-9]+)(\/[A-Za-z0-9._/-]+)$/.exec(location);
 const web=/^https:\/\/([^/?#@]+):([0-9]+)$/.exec(origin);
 const portValid=match=>Boolean(match&&Number(match[2])>=1&&Number(match[2])<=65535);
 validate('location',portValid(hdfs)&&/^(\/[A-Za-z0-9_-]{1,64}){1,8}\/\.snapshot\/[A-Za-z0-9_-]{1,64}\/[A-Za-z0-9_-]{1,64}$/.test(hdfs[3]),
  'hiveBaselineLocationInvalid');
 validate('webHdfsOrigin',portValid(web)&&Boolean(hdfs&&web[1].toLowerCase()===hdfs[1].toLowerCase()),'hiveBaselineWebOriginInvalid');
}

function dorisSettingsFromForm(root, baseline){
 const value=field=>root.querySelector('[data-field='+field+']').value;
 const settings={
  loadUrl:value('dorisLoadUrl').trim(),redirectOrigins:value('dorisRedirectOrigins').split(',').map(origin=>origin.trim()).filter(Boolean),
  replicas:Number(value('dorisReplicas')),buckets:Number(value('dorisBuckets')),secondaryIndexes:value('dorisIndexes'),
  maxMessageBytes:Number(value('maxKiB'))*1024
 };
 if(baseline)settings.parquetBaseline={file:value('dorisBaselineFile').trim(),backendId:Number(value('dorisBaselineBackend'))};
 return settings;
}

function clickHouseSettingsFromForm(root){
 const field=name=>root.querySelector('[data-field='+name+']');
 const keeperReplicas=Number(field('keeperReplicas').value);
 const baseline=field('clickHouseUseBaseline');
 if(!baseline.disabled&&baseline.checked){
  return {secondaryIndexes:'NONE',backupBaseline:{
   database:field('clickHouseBaselineDatabase').value.trim(),table:field('clickHouseBaselineTable').value.trim()
  }};
 }
 return {secondaryIndexes:'DATA_SKIPPING',...(keeperReplicas?{keeperReplicas}:{})};
}

function configureClickHouseBaseline(root, enabled, onChange){
 const toggle=root.querySelector('[data-field=clickHouseUseBaseline]');
 toggle.disabled=!enabled;
 toggle.parentElement.classList.toggle('hidden',!enabled);
 toggle.onchange=onChange;
 const selected=enabled&&toggle.checked;
 for(const name of ['clickHouseBaselineDatabase','clickHouseBaselineTable']){
  const input=root.querySelector('[data-field='+name+']');
  input.disabled=!selected;
  input.parentElement.classList.toggle('hidden',!selected);
 }
 return selected;
}

function configureDorisBaseline(root, enabled){
 for(const field of ['dorisBaselineFile','dorisBaselineBackend']){
  const input=root.querySelector('[data-field='+field+']');
  input.disabled=!enabled;
  input.parentElement.classList.toggle('hidden',!enabled);
 }
 for(const field of ['dorisReplicas','dorisBuckets']){
  const input=root.querySelector('[data-field='+field+']');
  if(enabled&&!input.readOnly){input.dataset.beforeBaseline=input.value;input.value='1';}
  if(!enabled&&input.dataset.beforeBaseline!==undefined){input.value=input.dataset.beforeBaseline;delete input.dataset.beforeBaseline;}
  input.readOnly=enabled;
 }
}

function resetTargetDraft(card,form,root){
 const mappings=card?card.querySelector('.mapping-fields'):$('first-extra-mappings');
 const routes=card?card.querySelector('.table-routes'):$('primary-table-routes');
 const notice=card?card.querySelector('[data-target-change]'):$('primary-target-change');
 if(!card)form.targetSchema.value='';
 for(const mapping of mappings.querySelectorAll('input'))mapping.value='';
 routes.replaceChildren();routes.open=false;
 root.replaceChildren();
 const policy=card?card.querySelector('[data-field=businessStructurePolicy]'):form.businessStructurePolicy;
 const mode=card?card.querySelector('[data-field=syncMode]'):form.syncMode;
 policy.value='CREATE_IF_MISSING';mode.value='SNAPSHOT_AND_INCREMENTAL';
 notice.textContent=t('targetProductChanged');notice.hidden=false;
}
Object.assign(messages.zh,{
 configurationChunk:'全量分块行数',configurationPoll:'增量轮询间隔（毫秒）',configurationRetry:'重试间隔（毫秒）',
 targetMappingSchema:'目标 Schema',targetMappingDatabase:'目标数据库',targetMappingMessage:'消息命名空间',targetMappingsHeading:'同步映射',targetMappingSource:'源端',
 wizardRuntimeSettings:'高级运行参数',wizardRuntimeSettingsHelp:'通常可保留默认值。分块行数用于全量，轮询与重试间隔单位为毫秒。',
 wizardRouteShard:'分片键',wizardRouteShardBucket:'桶',
 wizardStartupPosition:'配置的起点',wizardStartDefault:'由同步方式确定',wizardStartEarliest:'最早保留消息',
 wizardStartLatest:'最新消息',wizardStartQueue:'队列当前可消费消息',wizardSavedSourceCut:'已配置的来源切点',
 wizardPlanJson:'查看配置 JSON',redisTargetPrefix:'目标键前缀',redisTargetHint:'每条源记录写为一个 JSON 键值。目标必须启用 AOF、每次写入同步落盘并关闭淘汰。',mongoReceiptCollection:'回执集合',mongoTargetHint:'同步有主键的表。连接地址指定目标数据库，每张表写入一个新集合，列值保存在文档的 row 字段。',starRocksSnapshotTargetHint:'全量完成后通过 StarRocks 业务视图读取。同步日志可选择本地存储或 PostgreSQL。',wizardStructureConnectorPolicy:'此产品暂未开放使用已有结构。',
 wizardStructurePolicyHelp:'已有匹配表时可选择使用已有结构，并在下一步预检。',
 wizardScope:'同步对象范围',wizardScopeNamespace:'整个库或 Schema',wizardScopeTables:'仅同步勾选的表',
 SOURCE_TABLE_SELECTION_INVALID:'请为每个源库或 Schema 勾选至少一张表。',
 SOURCE_SELECTED_TABLE_NOT_VISIBLE:'源端存在无法访问的已选表，请检查对象名称和账号权限。',
 POSTGRESQL_PUBLICATION_TABLE_SELECTION_MISMATCH:'PostgreSQL 发布的表必须与所选表一致。'
});
Object.assign(messages.en,{
 configurationChunk:'Snapshot chunk rows',configurationPoll:'Polling interval (ms)',configurationRetry:'Retry interval (ms)',
 targetMappingSchema:'Target schema',targetMappingDatabase:'Target database',targetMappingMessage:'Message namespace',targetMappingsHeading:'Sync mappings',targetMappingSource:'Source',
 wizardRuntimeSettings:'Advanced runtime settings',wizardRuntimeSettingsHelp:'The defaults suit most tasks. Chunk rows apply to the snapshot. Poll and retry intervals are in milliseconds.',
 wizardRouteShard:'Shard key',wizardRouteShardBucket:'bucket',
 wizardStartupPosition:'Configured starting position',wizardStartDefault:'Follows the synchronization mode',
 wizardStartEarliest:'Earliest retained message',wizardStartLatest:'Latest message',wizardStartQueue:'Messages available in the queue',
 wizardSavedSourceCut:'Configured source cut',wizardPlanJson:'View configuration JSON',redisTargetPrefix:'Destination key prefix',redisTargetHint:'Each source row becomes a JSON string. The destination requires AOF, fsync on every write and no eviction.',mongoReceiptCollection:'Receipt collection',mongoTargetHint:'Copy tables with primary keys. The connection selects the database. Each table is written to a new collection, with columns in the row field.',starRocksSnapshotTargetHint:'StarRocks views expose rows after the full load completes. Use local storage or PostgreSQL for the journal.',wizardStructureConnectorPolicy:'Reusing existing table structures is unavailable for this connector.',
 wizardStructurePolicyHelp:'If matching tables already exist, select Use existing structure and check them in the review step.',
 wizardScope:'Synchronization scope',wizardScopeNamespace:'Entire database or schema',wizardScopeTables:'Selected tables only',
 SOURCE_TABLE_SELECTION_INVALID:'Select at least one table for each source database or schema.',
 SOURCE_SELECTED_TABLE_NOT_VISIBLE:'A selected table is missing or inaccessible. Check the name and account permissions.',
 POSTGRESQL_PUBLICATION_TABLE_SELECTION_MISMATCH:'The PostgreSQL publication must contain exactly the selected tables.'
});
Object.assign(messages.zh,{targetInstance:'目标',targetProductChanged:'目标产品已切换，请重新选择连接和目标映射。'});
Object.assign(messages.en,{targetInstance:'Destination',targetProductChanged:'Destination product changed. Select a connection and mappings for this destination.'});
Object.assign(messages.zh,{
 emqxTargetHelp:'指定一个 MQTT 主题。任务使用 QoS 1。先启动匹配的订阅，消费者可用事件 ID 对重放去重。',
 EMQX_SUBSCRIBER_UNAVAILABLE:'Broker 报告没有匹配订阅。请检查主题和订阅，恢复匹配的订阅后任务会自动重试。',
 EMQX_PUBLISH_FORBIDDEN:'Broker 拒绝发布。请让 EMQX 管理员授予连接账号对该主题的发布权限，再恢复目标。',
 rabbitNativeTargetHelp:'填写管理员预先创建的空 Stream 或 Super Stream。Super Stream 需要填写分区数。请为此任务保留各分区从第一条消息起的历史，以便重启后核对发布位点。',
 RABBIT_SUPER_STREAM_PARTITION_CONFIG_INVALID:'分区数填 2 到 8，或留空使用单个 Stream。请填写 RabbitMQ 已创建的逻辑名称。',
 RABBIT_STREAM_SOURCE_SUPER_STREAM_PARTITIONS_CHANGED:'源分区与任务配置不一致。请 RabbitMQ 管理员核对 vhost，并恢复原 Super Stream 分区和绑定，再恢复任务。',
 RABBIT_STREAM_TARGET_SUPER_STREAM_PARTITIONS_CHANGED:'目标分区与任务配置不一致。请 RabbitMQ 管理员核对 vhost，并恢复原分区、绑定和消息历史，再恢复目标。',
 RABBIT_STREAM_SOURCE_TLS_REJECTED:'Stream 源证书校验失败。请执行节点管理员核对 CA、证书有效期和 Broker 公布的地址。',
 RABBIT_STREAM_TARGET_TLS_REJECTED:'Stream 目标证书校验失败。请执行节点管理员核对 CA、证书有效期和 Broker 公布的地址。',
 RABBIT_STREAM_TARGET_STREAM_MISSING:'找不到目标 Stream。首次运行请让 Broker 管理员预建任务专用 Stream。续传时请恢复原来的 Stream 和存储。',
 RABBIT_STREAM_TARGET_ORIGIN_MISSING:'当前 Stream 缺少原发布历史。请让 Broker 管理员恢复原存储，并由 RivoMesh 运维核对原回执。',
 RABBIT_STREAM_TARGET_ALREADY_OWNED:'目标 Stream 已有其他发布历史。请让 Broker 管理员提供任务独占的空 Stream。',
 RABBIT_STREAM_TARGET_ORIGIN_EXPIRED:'目标 Stream 的第一条记录已过保留期。请让 Broker 管理员恢复原历史，或与 RivoMesh 运维制定重建方案。'
});
Object.assign(messages.en,{
 emqxTargetHelp:'Enter an MQTT topic for QoS 1 delivery. Start a matching subscriber first. Consumers can deduplicate retries by event ID.',
 EMQX_SUBSCRIBER_UNAVAILABLE:'The broker reports no matching subscription. Check the topic and restore a matching subscriber for automatic retry.',
 EMQX_PUBLISH_FORBIDDEN:'The broker rejected publishing. Ask the EMQX administrator to grant the connection account access to the topic, then resume.',
 rabbitNativeTargetHelp:'Enter an empty Stream or Super Stream created by the broker administrator. For a Super Stream, enter its partition count. Dedicate the destination to this task and retain each partition from its first message.',
 RABBIT_SUPER_STREAM_PARTITION_CONFIG_INVALID:'Enter a count from 2 to 8 or leave it blank for a single stream. Use the logical name already created in RabbitMQ.',
 RABBIT_STREAM_SOURCE_SUPER_STREAM_PARTITIONS_CHANGED:'The source partitions differ from the task configuration. Ask the RabbitMQ administrator to check the vhost and restore the original partitions and bindings before resuming.',
 RABBIT_STREAM_TARGET_SUPER_STREAM_PARTITIONS_CHANGED:'The destination partitions differ from the task configuration. Ask the RabbitMQ administrator to check the vhost and restore the original partitions, bindings and retained messages before resuming.',
 RABBIT_STREAM_SOURCE_TLS_REJECTED:'Stream source certificate verification failed. Ask the executor administrator to check the CA, certificate validity and advertised broker address.',
 RABBIT_STREAM_TARGET_TLS_REJECTED:'Stream destination certificate verification failed. Ask the executor administrator to check the CA, certificate validity and advertised broker address.',
 RABBIT_STREAM_TARGET_STREAM_MISSING:'The target stream is missing. Ask the broker administrator to provision a dedicated stream for a new task or restore the original stream and storage for a restart.',
 RABBIT_STREAM_TARGET_ORIGIN_MISSING:'The stream lacks its original publication history. Ask the broker administrator to restore the original store and RivoMesh operations to verify the saved receipt.',
 RABBIT_STREAM_TARGET_ALREADY_OWNED:'The target stream has another publication history. Ask the broker administrator for a dedicated empty stream.',
 RABBIT_STREAM_TARGET_ORIGIN_EXPIRED:'The first stream record is past retention. Ask the broker administrator to restore its history, or plan a rebuild with RivoMesh operations.'
});
document.addEventListener('rivomesh-connector-catalog',()=>{if($('create-dialog').open)wizardMode();});
function targetMode(card){
 const f=$('create-form').elements,select=card?card.querySelector('[data-field=product]'):f.targetType;
 for(const row of window.RivomeshConnections?.providedTargetProducts()||[]){
  if([...select.options].some(option=>option.value===row.id))continue;
  const option=text('option',(row.messageConnector||row.jdbcConnector||row.analyticalConnector||row.fileConnector).name);
  option.value=row.id;select.append(option);
 }
 const gaussMode=wizardGaussMode(),gaussIncremental=['CENTRALIZED_B','CN_INCREMENTAL'].includes(gaussMode),gaussFull=['CENTRALIZED_B_FULL','CN_FULL'].includes(gaussMode),gaussDn=gaussMode==='DISTRIBUTED';
 const type=wizardSource(),allowed=['POSTGRESQL','ORACLE'].includes(type)?['POSTGRESQL','MYSQL',...mysqlVariantProducts,'OCEANBASE','CLICKHOUSE','DORIS','HIVE','GAUSS','OPENGAUSS','GAUSSDB','KINGBASE','DM','GBASE_8C','ORACLE','SQLSERVER']:null;
 for(const option of select.options){
  const sharedMessaging=messagingProduct(option.value);
  if(providedFile(type)||providedFile(option.value)){
   option.disabled=providedFile(type)?option.value!=='POSTGRESQL':type!=='POSTGRESQL';
   continue;
  }
  if(window.RivomeshConnections?.providerProblem?.(option.value)){option.disabled=true;continue;}
  if(providedAnalytical(option.value)){option.disabled=type!=='MYSQL';continue;}
  if(providedMessage(option.value)||providedJdbc(option.value)){option.disabled=!['MYSQL','POSTGRESQL'].includes(type);continue;}
  option.disabled=mppTargets.has(option.value)||['STARROCKS','MONGODB','REDIS','OPENSEARCH','QDRANT','APACHE_AGE','PARQUET'].includes(option.value)?type!=='POSTGRESQL':['DORIS','CLICKHOUSE','STARROCKS'].includes(type)&&(analyticalAdapters.has(option.value)||sharedMessaging)?true:gaussDn?!['REDIS_STREAMS','KAFKA','NATS_JETSTREAM'].includes(option.value):gaussIncremental||gaussFull?option.value!=='POSTGRESQL':option.value==='IBM_DB2'?!['MYSQL','POSTGRESQL','IBM_DB2'].includes(type):type==='IBM_DB2'?!['MYSQL','POSTGRESQL'].includes(option.value):['MONGODB','REDIS','HBASE','SAP_HANA','OPENSEARCH','QDRANT','APACHE_AGE','PARQUET'].includes(type)?option.value!=='POSTGRESQL':['EMQX','IBM_MQ'].includes(option.value)?type!=='MYSQL':option.value==='RABBITMQ_STREAM'?!['MYSQL','POSTGRESQL','ORACLE','SQLSERVER','ROCKETMQ'].includes(type):messageSource(type)?option.value!=='POSTGRESQL'&&(!['KAFKA','NATS_JETSTREAM','ROCKETMQ'].includes(type)||option.value!=='KAFKA')
   :type==='OPENGAUSS'?!['POSTGRESQL','MYSQL','OPENGAUSS'].includes(option.value)
     :type==='GAUSSDB'?!['POSTGRESQL','MYSQL','OPENGAUSS','GAUSSDB'].includes(option.value)
   :option.value==='GAUSSDB'&&!['MYSQL','POSTGRESQL'].includes(type)||Boolean(allowed&&!allowed.includes(option.value)&&!sharedMessaging);
 }
 if(!select.value||select.selectedOptions[0]?.disabled){
  select.value=gaussDn?'REDIS_STREAMS':'POSTGRESQL';
  const url=card?card.querySelector('[data-field=url]'):f.targetUrl;
  url.value=defaultUrl(select.value);
 }
 window.RivomeshConnections?.decorateProduct(select,{rabbitProfiles:true});
 const product=select.value,messaging=messagingProduct(product),fileProvider=providedFile(product),jdbcProvider=providedJdbc(product),analyticalProvider=providedAnalytical(product),doris=product==='DORIS',hive=product==='HIVE',dm=product==='DM',clickhouse=product==='CLICKHOUSE',root=card?card.querySelector('.messaging-settings'):$('primary-messaging');
 if(select.dataset.configuredProduct&&select.dataset.configuredProduct!==product)resetTargetDraft(card,f,root);
 select.dataset.configuredProduct=product;
 const targetFields=card||$('step-1');
 const mappingCaption=targetNamespaceCaption(product);
 for(const label of targetFields.querySelectorAll('[data-wizard-target-namespace]')){
  if(!card&&label.closest('#extra-targets'))continue;
  label.dataset.i18n=mappingCaption;label.textContent=t(mappingCaption);
 }
 if(!root.children.length){root.append(text('p',t('messageHelp'),'callout'),makeInput('messageStream','stream','RIVOMESH'),makeInput('rabbitSuperStreamPartitions','superStreamPartitions','','number'),makeInput('messageTopic','topic','rivomesh.events'),makeInput('rabbitReceiptStream','rabbitReceiptStream','','checkbox'),makeInput('pulsarAdmin','adminUrl','http://127.0.0.1:8080'),makeInput('pulsarCluster','cluster','standalone'),makeInput('rocketBroker','broker','broker-a'),makeInput('rocketRetention','minimumRetentionHours','87600','number'),makeInput('rocketControllerEndpoints','rocketmqControllerEndpoints',''),makeSelect('kafkaSecurity','securityProtocol',['PLAINTEXT','SSL','SASL_PLAINTEXT','SASL_SSL']),makeSelect('kafkaMechanism','saslMechanism',['PLAIN','SCRAM-SHA-256','SCRAM-SHA-512']),makeInput('messageReplicas','replicas','1','number'),makeInput('messageMaxKiB','maxKiB','1024','number'),makeSelect('clickHouseKeeperReplicas','keeperReplicas',['0','3','4','5','6','7','8','9']),makeInput('dorisLoadUrl','dorisLoadUrl','http://127.0.0.1:8040'),makeInput('dorisRedirectOrigins','dorisRedirectOrigins',''),makeInput('dorisReplicas','dorisReplicas','3','number'),makeInput('dorisBuckets','dorisBuckets','4','number'),makeSelect('dorisIndexes','dorisIndexes',['INVERTED','NONE']),makeInput('dmAcknowledgement','dmAcknowledgement','','checkbox'),makeInput('hiveAcknowledgement','hiveAcknowledgement','','checkbox'),makeInput('hiveTimeout','hiveTimeout','300','number'));root.querySelector('[data-field=hiveTimeout]').min=1;root.querySelector('[data-field=hiveTimeout]').max=1800;root.querySelector('[data-field=dorisRedirectOrigins]').required=false;root.querySelector('[data-field=dorisReplicas]').min=1;root.querySelector('[data-field=dorisReplicas]').max=5;root.querySelector('[data-field=dorisBuckets]').min=1;root.querySelector('[data-field=dorisBuckets]').max=64;root.querySelector('[data-field=minimumRetentionHours]').min=1;root.querySelector('[data-field=minimumRetentionHours]').max=2147483647;root.querySelector('[data-field=replicas]').min=1;root.querySelector('[data-field=replicas]').max=5;root.querySelector('[data-field=rocketmqControllerEndpoints]').required=false;root.querySelector('[data-field=maxKiB]').min=1;root.querySelector('[data-field=maxKiB]').max=16384;}
 if(!root.querySelector('[data-field=qdrantDimensions]')){
  const label=makeInput('qdrantDimensions','qdrantDimensions','','number'),input=label.querySelector('input');
  input.min=1;input.max=4096;root.append(label);
 }
 const standalone=root.querySelector('[data-field=keeperReplicas] option[value="0"]');
 if(!root.querySelector('[data-field=listenerName]')){
  const listener=makeInput('pulsarListenerName','listenerName','');
  const input=listener.querySelector('input');
  input.required=false;input.maxLength=128;
  root.append(listener);
 }

 if(!root.querySelector('[data-field=dorisBaselineFile]')){
  const file=makeInput('dorisBaselineFile','dorisBaselineFile','');
  const fileInput=file.querySelector('input');
  fileInput.placeholder='retained.parquet';
  fileInput.maxLength=72;
  const backend=makeInput('dorisBaselineBackend','dorisBaselineBackend','');
  const backendInput=backend.querySelector('input');
  backendInput.inputMode='numeric';
  backendInput.maxLength=16;
  root.append(file,backend);
 }
 if(!root.querySelector('[data-field=clickHouseUseBaseline]')){
  const toggle=makeInput('clickHouseUseBaseline','clickHouseUseBaseline','','checkbox');
  toggle.querySelector('input').required=false;
  root.append(toggle,makeInput('clickHouseBaselineDatabase','clickHouseBaselineDatabase',''),
   makeInput('clickHouseBaselineTable','clickHouseBaselineTable',''));
 }
 if(!root.querySelector('[data-field=gbase8aBaselineFile]')){
  root.append(makeInput('gbase8aBaselineFile','gbase8aBaselineFile',''),
   makeInput('gbase8aBaselineSha256','gbase8aBaselineSha256',''));
 }
 if(!root.querySelector('[data-field=hiveBaselineDatabase]')){
  for(const field of Object.values(hiveBaselineFields))root.append(makeInput(field,field,''));
  root.querySelector('[data-field=hiveBaselineSnapshotId]').inputMode='numeric';
 }
 standalone.dataset.i18n='clickHouseSingleServer';standalone.textContent=t('clickHouseSingleServer');
 const metadata=card?card.querySelector('[data-field=metadataSchema]'):f.metadataSchema;
 root.querySelector('[data-field=superStreamPartitions]').min=2;
 root.querySelector('[data-field=superStreamPartitions]').max=8;
 if(root.dataset.product&&root.dataset.product!==product){if(product==='ROCKETMQ')root.querySelector('[data-field=cluster]').value='BusinessCluster';if(product==='PULSAR'){root.querySelector('[data-field=cluster]').value='standalone';root.querySelector('[data-field=adminUrl]').value='http://127.0.0.1:8080';}if(product==='RABBITMQ'){root.querySelector('[data-field=adminUrl]').value='http://127.0.0.1:15672';root.querySelector('[data-field=rabbitReceiptStream]').checked=false;}if(product==='ACTIVEMQ_CLASSIC'){root.querySelector('[data-field=broker]').value='rivomesh-core';root.querySelector('[data-field=stream]').value='rivomesh';root.querySelector('[data-field=adminUrl]').value='http://127.0.0.1:8161/api/jolokia/';}if(product==='ACTIVEMQ_ARTEMIS'){root.querySelector('[data-field=broker]').value='';root.querySelector('[data-field=stream]').value='rivomesh';}}
 const streamCaption=root.querySelector('[data-field=stream]').previousElementSibling;streamCaption.dataset.i18n=product==='IBM_MQ'?'messageQueue':['ACTIVEMQ_ARTEMIS','ACTIVEMQ_CLASSIC'].includes(product)?'artemisQueuePrefix':'messageStream';streamCaption.textContent=t(streamCaption.dataset.i18n);const brokerCaption=root.querySelector('[data-field=broker]').previousElementSibling;brokerCaption.dataset.i18n=product==='ACTIVEMQ_CLASSIC'?'classicBroker':product==='ACTIVEMQ_ARTEMIS'?'artemisBrokerName':'rocketBroker';brokerCaption.textContent=t(brokerCaption.dataset.i18n);const topicCaption=root.querySelector('[data-field=topic]').previousElementSibling;topicCaption.dataset.i18n=product==='ROCKETMQ'?'rocketTopicPrefix':'messageTopic';topicCaption.textContent=t(topicCaption.dataset.i18n);const clusterCaption=root.querySelector('[data-field=cluster]').previousElementSibling;clusterCaption.dataset.i18n=product==='ROCKETMQ'?'rocketCluster':'pulsarCluster';clusterCaption.textContent=t(clusterCaption.dataset.i18n);const copies=root.querySelector('[data-field=replicas]').previousElementSibling;copies.dataset.i18n=product==='ACTIVEMQ_ARTEMIS'?'artemisCopies':product==='PULSAR'?'pulsarCopies':'messageReplicas';copies.textContent=t(copies.dataset.i18n);root.dataset.product=product;const topic=root.querySelector('[data-field=topic]');if(product==='PULSAR'&&!topic.value.startsWith('persistent://'))topic.value='persistent://public/default/rivomesh_events';if(product==='KAFKA'&&topic.value.startsWith('persistent://'))topic.value='rivomesh.events';if(product==='ROCKETMQ'&&!/^[A-Za-z][A-Za-z0-9_-]{0,47}$/.test(topic.value))topic.value='rivomesh_events';const replicaCount=root.querySelector('[data-field=replicas]');
 replicaCount.min=1;replicaCount.max=['ROCKETMQ','ACTIVEMQ_ARTEMIS','ACTIVEMQ_CLASSIC'].includes(product)?1:5;
 replicaCount.readOnly=['ROCKETMQ','RABBITMQ_STREAM','EMQX','IBM_MQ'].includes(product);
 if(['EMQX','IBM_MQ','ROCKETMQ','RABBITMQ_STREAM','ACTIVEMQ_ARTEMIS','ACTIVEMQ_CLASSIC'].includes(product))replicaCount.value='1';
 if(product==='ROCKETMQ')refreshRocketControllers(root);
 root.querySelector('[data-field=rocketmqControllerEndpoints]').oninput=()=>refreshRocketControllers(root);
 const adminCaption=root.querySelector('[data-field=adminUrl]').previousElementSibling;adminCaption.dataset.i18n=product==='ACTIVEMQ_CLASSIC'?'classicAdmin':product==='RABBITMQ'?'rabbitAdmin':'pulsarAdmin';adminCaption.textContent=t(adminCaption.dataset.i18n);const help=root.querySelector('p');help.dataset.i18n=product==='DM'?'dmHelp':product==='GBASE_8S'?'gbase8sHelp':product==='GBASE_8C'?'gbase8cHelp':product==='KINGBASE'?'kingbaseHelp':product==='HIVE'?'hiveHelp':product==='OCEANBASE'?'oceanBaseHelp':product==='DORIS'?'dorisHelp':product==='CLICKHOUSE'?'clickHouseHelp':product==='ACTIVEMQ_CLASSIC'?'classicHelp':product==='ACTIVEMQ_ARTEMIS'?'artemisHelp':product==='ROCKETMQ'?'rocketHelp':product==='RABBITMQ_STREAM'?'rabbitNativeTargetHelp':product==='EMQX'?'emqxTargetHelp':product==='IBM_MQ'?'ibmMqTargetHelp':'messageHelp';help.textContent=t(help.dataset.i18n);root.classList.toggle('hidden',!messaging&&!jdbcProvider&&!analyticalProvider&&!doris&&product!=='CLICKHOUSE'&&product!=='OCEANBASE'&&product!=='KINGBASE'&&product!=='GBASE_8C'&&product!=='GBASE_8S'&&product!=='QDRANT'&&!hive&&!dm);help.hidden=product==='QDRANT'||Boolean(jdbcProvider||analyticalProvider);root.querySelectorAll('input[data-field],select[data-field]').forEach(input=>{
   const field=input.dataset.field;let visible=messaging&&!providedMessage(product);
   if(field==='stream'){
    visible=['RABBITMQ_STREAM','NATS_JETSTREAM','REDIS_STREAMS','ACTIVEMQ_ARTEMIS','ACTIVEMQ_CLASSIC','IBM_MQ'].includes(product);
    if(product==='IBM_MQ')input.pattern='[A-Z][A-Z0-9_.\\-]{0,47}';else input.removeAttribute('pattern');
   }
   if(field==='listenerName')visible=product==='PULSAR';
   if(field==='topic')visible=['KAFKA','PULSAR','ROCKETMQ','EMQX'].includes(product);
   if(field==='replicas'&&['EMQX','IBM_MQ'].includes(product))visible=false;
   if(field==='maxKiB'){
    input.max=product==='IBM_MQ'?1024:16384;
    if(product==='IBM_MQ'&&Number(input.value)>1024)input.value='1024';
   }
   if(field==='superStreamPartitions'){visible=product==='RABBITMQ_STREAM';input.required=false;}
   if(field==='rabbitReceiptStream'){visible=product==='RABBITMQ';input.required=false;}
   if(field==='adminUrl'){
    visible=['PULSAR','ACTIVEMQ_CLASSIC'].includes(product)||product==='RABBITMQ'&&root.querySelector('[data-field=rabbitReceiptStream]').checked;
    input.required=visible;
   }if(field==='cluster')visible=['PULSAR','ROCKETMQ'].includes(product);if(field==='broker'){visible=['ROCKETMQ','ACTIVEMQ_ARTEMIS','ACTIVEMQ_CLASSIC'].includes(product);input.required=['ROCKETMQ','ACTIVEMQ_CLASSIC'].includes(product);}if(field==='minimumRetentionHours'||field==='rocketmqControllerEndpoints')visible=product==='ROCKETMQ';
   if(field==='securityProtocol')visible=product==='KAFKA';
   if(field==='saslMechanism')visible=product==='KAFKA'&&root.querySelector('[data-field=securityProtocol]').value.startsWith('SASL_');
   if(field.startsWith('doris'))visible=doris;if(field.startsWith('hive'))visible=hive;if(field==='dmAcknowledgement')visible=dm;if(field==='qdrantDimensions')visible=product==='QDRANT';if(field==='keeperReplicas')visible=clickhouse;if(field==='maxKiB')visible=messaging||doris||hive;input.disabled=!visible;input.parentElement.classList.toggle('hidden',!visible);
 });
 const provider=providedMessage(product)||jdbcProvider||analyticalProvider;
 let providerFields=root.querySelector('[data-message-connector-options]');
 if(providerFields?.dataset.product!==product){providerFields?.remove();providerFields=null;}
 if(provider&&!providerFields){
  providerFields=text('div');
  providerFields.dataset.messageConnectorOptions='';
  providerFields.dataset.product=product;
  for(const option of provider.options||[]){
   const input=text('input');
   input.dataset.connectorOption=option.key;
   input.value=option.defaultValue??'';
   input.required=option.required;input.maxLength=2048;
   const label=text('label');
   label.append(text('span',lang==='zh'?option.labelZh:option.label),input);
   providerFields.append(label);
  }
  root.append(providerFields);
 }
 root.querySelector('[data-field=rabbitReceiptStream]').onchange=()=>targetMode(card);root.querySelector('[data-field=securityProtocol]').onchange=()=>targetMode(card);metadata.disabled=Boolean(fileProvider)||messaging||['GBASE_8S','REDIS','OPENSEARCH','QDRANT','APACHE_AGE','PARQUET'].includes(product);
 if(fileProvider||['REDIS','OPENSEARCH','QDRANT','APACHE_AGE','PARQUET'].includes(product))metadata.value='sync_meta';
 metadata.parentElement.classList.toggle('hidden',metadata.disabled);
 const caption=metadata.previousElementSibling;
 caption.dataset.i18n=product==='MONGODB'?'mongoReceiptCollection'
  :databaseMappingProducts.has(product)?'targetReceiptDatabase':'targetReceiptSchema';
 caption.textContent=t(caption.dataset.i18n);
 configureTableRoutes(card?card.querySelector('.table-routes'):$('primary-table-routes'),product);
 const syncMode=card?card.querySelector('[data-field=syncMode]'):f.syncMode;
 const businessStructure=card?card.querySelector('[data-field=businessStructurePolicy]'):f.businessStructurePolicy;
 businessStructure.disabled=Boolean(providedFile(type))||['REDIS','HBASE','SAP_HANA','OPENSEARCH','QDRANT','APACHE_AGE','PARQUET'].includes(type)||!['POSTGRESQL','MYSQL'].includes(product);
 businessStructure.onchange=()=>window.RivomeshConnections?.syncWizard();
 const structureField=businessStructure.closest('label');
 structureField.classList.toggle('hidden',messaging);
 if(businessStructure.disabled)businessStructure.value='CREATE_IF_MISSING';
 businessStructure.querySelector('option[value=CREATE_IF_MISSING]').disabled=gaussIncremental;
 if(gaussIncremental){
  if(!businessStructure.dataset.beforeGaussMode)businessStructure.dataset.beforeGaussMode=businessStructure.value;
  businessStructure.value='USE_EXISTING';
 }else if(businessStructure.dataset.beforeGaussMode){
  if(!businessStructure.disabled)businessStructure.value=businessStructure.dataset.beforeGaussMode;
  delete businessStructure.dataset.beforeGaussMode;
 }
 let policyNote=structureField.querySelector('[data-wizard-structure-note]');
 if(!policyNote){
  policyNote=text('small','','subtle');policyNote.dataset.wizardStructureNote='';
  structureField.append(policyNote);
 }
 policyNote.dataset.i18n=fileProvider?'mountedFileTargetHelp':product==='REDIS'?'redisTargetHint':product==='MONGODB'?'mongoTargetHint':product==='STARROCKS'?'starRocksSnapshotTargetHint':product==='OPENSEARCH'?'openSearchTargetHint':product==='QDRANT'?'qdrantTargetHint':product==='APACHE_AGE'?'ageTargetHint':product==='PARQUET'?'parquetTargetHint':gaussIncremental?'gaussExistingTargetHint':businessStructure.disabled?'wizardStructureConnectorPolicy':'wizardStructurePolicyHelp';
 policyNote.textContent=t(policyNote.dataset.i18n);
 for(const option of businessStructure.options){
  option.dataset.i18n='structurePolicy_'+option.value;
  option.textContent=t(option.dataset.i18n);
 }
 const source=wizardSource();
 const verifiedBaselineSupported=product==='POSTGRESQL'&&(gaussIncremental||['MYSQL','POSTGRESQL'].includes(source))
  ||['MYSQL','SQLSERVER','GAUSS','OPENGAUSS','KINGBASE','GBASE_8C','GBASE_8S','OCEANBASE','ORACLE','DM'].includes(product)&&source==='MYSQL';
 const keeper=root.querySelector('[data-field=keeperReplicas]');
 const clickHouseChanges=product==='CLICKHOUSE'&&source==='MYSQL'&&Number(keeper.value||0)===0;
 const dorisChanges=doris&&source==='MYSQL';
 const gbase8aChanges=product==='GBASE_8A'&&source==='MYSQL';
 const hiveChanges=hive&&source==='MYSQL';
 const changesOnlySupported=source==='PERCONA_SERVER'&&product==='POSTGRESQL'||messageSource(source)||messaging||verifiedBaselineSupported||clickHouseChanges||dorisChanges||gbase8aChanges||hiveChanges;
 keeper.onchange=()=>targetMode(card);
 if(syncMode.dataset.product!==product||syncMode.dataset.messageSource!==String(messageSource(source))){
  syncMode.dataset.product=product;
  syncMode.dataset.messageSource=String(messageSource(source));
  if(syncMode.value!=='SNAPSHOT_ONLY')syncMode.value=messaging?'INCREMENTAL_ONLY':'SNAPSHOT_AND_INCREMENTAL';
 }
 const changesOnlyRequired=gaussIncremental||gaussDn||messageSource(source)||['RABBITMQ_STREAM','EMQX','IBM_MQ'].includes(product);
 const snapshotOnly=Boolean(fileProvider)||['HBASE','REDIS','SAP_HANA','OPENSEARCH','QDRANT','APACHE_AGE','PARQUET'].includes(source)||['STARROCKS','OPENSEARCH','QDRANT','APACHE_AGE','PARQUET'].includes(product)||!(gaussIncremental||gaussFull||gaussDn)&&(['GAUSSDB','IBM_DB2','KINGBASE','DM','GBASE_8C','GBASE_8S','GREENPLUM','CLOUDBERRY'].includes(source)||catalogSnapshotProduct(source)&&!['PERCONA_SERVER','MONGODB'].includes(source));
 if(providedMessage(product))syncMode.value='SNAPSHOT_AND_INCREMENTAL';
 else if(snapshotOnly)syncMode.value='SNAPSHOT_ONLY';
 else if(gaussFull)syncMode.value='SNAPSHOT_AND_INCREMENTAL';
 else if(changesOnlyRequired)syncMode.value='INCREMENTAL_ONLY';
 else if(!changesOnlySupported&&syncMode.value==='INCREMENTAL_ONLY')syncMode.value='SNAPSHOT_AND_INCREMENTAL';
 for(const option of syncMode.options){
  option.disabled=providedMessage(product)?option.value!=='SNAPSHOT_AND_INCREMENTAL':snapshotOnly?option.value!=='SNAPSHOT_ONLY':gaussFull?option.value!=='SNAPSHOT_AND_INCREMENTAL':changesOnlyRequired?option.value!=='INCREMENTAL_ONLY':option.value==='INCREMENTAL_ONLY'&&!changesOnlySupported;
  option.dataset.i18n='mode_'+option.value;
  option.textContent=t(option.dataset.i18n);
 }
 syncMode.onchange=()=>targetMode(card);
 const baseline=verifiedBaselineSupported&&syncMode.value==='INCREMENTAL_ONLY';
 const dorisBaseline=dorisChanges&&syncMode.value==='INCREMENTAL_ONLY';
 const gbase8aBaseline=gbase8aChanges&&syncMode.value==='INCREMENTAL_ONLY';
 const hiveBaseline=hiveChanges&&syncMode.value==='INCREMENTAL_ONLY';
 const analyticalChanges=(clickHouseChanges||dorisChanges||gbase8aChanges||hiveChanges)&&syncMode.value==='INCREMENTAL_ONLY';
 const clickHouseBaseline=configureClickHouseBaseline(root,clickHouseChanges&&analyticalChanges,()=>targetMode(card));
 configureDorisBaseline(root,dorisBaseline);
 if(dorisBaseline){help.dataset.i18n='dorisBaselineHelp';help.textContent=t(help.dataset.i18n);}
 for(const name of ['gbase8aBaselineFile','gbase8aBaselineSha256']){
  const input=root.querySelector('[data-field='+name+']');
  input.disabled=!gbase8aBaseline;
  input.parentElement.classList.toggle('hidden',!gbase8aBaseline);
 }
 if(gbase8aBaseline){root.classList.remove('hidden');help.dataset.i18n='gbase8aBaselineHelp';help.textContent=t(help.dataset.i18n);}
 for(const name of Object.values(hiveBaselineFields)){
  const input=root.querySelector('[data-field='+name+']');
  input.disabled=!hiveBaseline;
  input.parentElement.classList.toggle('hidden',!hiveBaseline);
 }
 if(hiveBaseline){help.dataset.i18n='hiveBaselineHelp';help.textContent=t(help.dataset.i18n);}
 const modeLabel=syncMode.parentElement;
 let hint=modeLabel.querySelector('[data-baseline-hint]');
 if((baseline||analyticalChanges)&&!hint){hint=text('span','','subtle');hint.dataset.baselineHint='';modeLabel.append(hint);}
 if(hint){
  hint.hidden=!baseline&&!analyticalChanges;
  hint.textContent=t(gaussIncremental?'gaussTargetBaselineHint':hiveBaseline?'targetHiveBaselineHint':gbase8aBaseline?'targetGbase8aBaselineHint':dorisBaseline?'targetDorisBaselineHint':clickHouseBaseline?'targetClickHouseBaselineHint':
   analyticalChanges?'targetAnalyticalChangesHint':product==='OCEANBASE'?'targetOceanBaseBaselineHint':
   product==='ORACLE'?'targetOracleBaselineHint':
   product==='GBASE_8S'?'targetGbase8sBaselineHint':
   product==='DM'?'targetDmBaselineHint':
   ['GAUSS','OPENGAUSS'].includes(product)?'targetOpenGaussBaselineHint':'targetBaselineHint');
 }
 const uniquePolicy=card?card.querySelector('[data-field=uniquePolicy]'):f.uniquePolicy;
 const fixed=Boolean(fileProvider)||baseline||messaging||mppTargets.has(product)||['GBASE_8A','CLICKHOUSE','DORIS','HIVE','STARROCKS','MONGODB','REDIS'].includes(product);
 for(const option of uniquePolicy.options){
  option.dataset.i18n='uniquePolicy_'+option.value;option.textContent=t(option.dataset.i18n);
  option.disabled=fixed&&option.value==='PRESERVE';
 }
 if(fixed)uniquePolicy.value='DOWNGRADE_BUSINESS';
 uniquePolicy.disabled=messaging;
 const indexPolicy=uniquePolicy.closest('.wizard-target-index-policy');
 indexPolicy.hidden=Boolean(fileProvider)||messaging||['STARROCKS','MONGODB','REDIS','OPENSEARCH','QDRANT','APACHE_AGE','PARQUET'].includes(product);
 if(indexPolicy.hidden)indexPolicy.open=false;
}

function maskPlan(value){if(Array.isArray(value))return value.map(maskPlan);if(value&&typeof value==='object'){const result={};Object.entries(value).forEach(([key,item])=>result[key]=/password|token|secret/i.test(key)?'••••':/url$/i.test(key)&&typeof item==='string'?item.replace(/\/\/[^/@]+@/,'//••••@').replace(/([?&;](?:password|sslpassword|token|access_token|secret)=)[^&]*/ig,'$1••••'):maskPlan(item));return result;}return value;}
function validateStep(index){const f=$('create-form').elements;
 if(index===0&&window.RivomeshConnections?.wizardGaussProvision()?.busy){
  $('create-error').textContent=t('gaussSlotProvisionWait');
  return false;
 }
 if(window.RivomeshConnections?.wizardSelectionsValid(index===0?'SOURCE':'SINK')===false)return false;
 const gaussMode=wizardGaussMode();
 const gaussCapture=Boolean(gaussMode&&gaussMode!=='SNAPSHOT');
 if(index===0&&gaussMode&&window.RivomeshConnections?.wizardGaussSource()?.loading){
  $('create-error').textContent=t('gaussDetecting');
  return false;
 }
 if(index===0&&gaussMode==='SNAPSHOT'&&window.RivomeshConnections?.wizardGaussSource()?.snapshot===false){
  $('create-error').textContent=t('gaussModeUnavailable');
  return false;
 }
 if(index===0&&gaussCapture){
  const probe=window.RivomeshConnections?.wizardGaussSource();
  const supported=f.gaussSourceProfile.value==='FULL_AND_INCREMENTAL'?probe?.fullAndIncremental:probe?.incremental;
  if(!supported){
   $('create-error').textContent=t('gaussModeUnavailable');
   f.gaussSourceProfile.focus();
   return false;
  }
 }
 if(index===0){
  const type=wizardSource();
  if(type==='KAFKA'){
   const addresses=kafkaBootstrap(f.kafkaSourceBootstrap.value);
   const valid=addresses.length<=20&&new Set(addresses.map(value=>value.toLowerCase())).size===addresses.length
    &&addresses.every(value=>{const m=/^(?:\[[a-f0-9:.]+\]|[a-z0-9][a-z0-9._-]*):([0-9]{1,5})$/i.exec(value);
     return m&&Number(m[1])>0&&Number(m[1])<=65535;});
   f.kafkaSourceBootstrap.setCustomValidity(valid?'':t('kafkaSourceBootstrapInvalid'));
  }else if(type==='REDIS_STREAMS'||type==='REDIS'){
   const address=type==='REDIS'?f.redisKeySourceUrl:f.redisSourceUrl;
   const endpoint=address.value.trim();
   address.setCustomValidity(/^rediss?:\/\/(\[[a-f0-9:.]+\]|[a-z0-9][a-z0-9._-]*)(?::[0-9]{1,5})?(?:\/[0-9]+)?$/i.test(endpoint)
    ?'':t('redisSourceEndpointInvalid'));
  }else if(type==='PULSAR'){
   const endpoint=f.pulsarSourceUrl.value.trim(),admin=f.pulsarSourceAdmin.value.trim();
   const tls=endpoint.startsWith('pulsar+ssl://');
   f.pulsarSourceUrl.setCustomValidity(/^(?:pulsar|pulsar\+ssl):\/\//.test(endpoint)
    &&admin.startsWith(tls?'https://':'http://')?'':t('pulsarSourceEndpointInvalid'));
  }else if(type==='NATS_JETSTREAM'){
   const primary=f.natsSourceUrl.value.trim(),extra=f.natsSourceExtra.value.trim(),prefix=primary.split('://')[0];
   const candidates=[primary,...(extra?extra.split(',').map(value=>value.trim()):[])];
   const valid=candidates.every(value=>/^(?:nats|tls):\/\/(?:\[[a-f0-9:.]+\]|[a-z0-9][a-z0-9._-]*)(?::[0-9]{1,5})?$/i.test(value)
    &&value.startsWith(prefix+'://'));
   f.natsSourceUrl.setCustomValidity(valid?'':t('CONNECTION_ENDPOINT_INVALID'));
  }else if(type==='ORACLE'){
   const tables=oracleTables(),valid=tables.length>0&&tables.length<=200&&new Set(tables).size===tables.length&&tables.every(name=>/^[A-Z][A-Z0-9_]{0,127}\.[A-Z][A-Z0-9_]{0,127}$/.test(name));
   f.oracleTables.setCustomValidity(valid?'':t('oracleTableListInvalid'));
   const cut=f.oracleStartCut.value.trim();
   f.oracleStartCut.setCustomValidity(!cut||validOracleStartCut(cut)?'':t('ORACLE_HISTORICAL_CUT_INVALID'));
   const scn=f.oracleStartScn.value.trim();
   f.oracleStartScn.setCustomValidity(!scn||validOracleStartCut(cut)&&/^[1-9][0-9]{0,19}$/.test(scn)
    ?'':t('ORACLE_HISTORICAL_CUT_INVALID'));
   for(const field of [f.oracleRootUrl,f.oraclePdbUrl])field.setCustomValidity(field.value.trim().startsWith('jdbc:oracle:thin:@')?'':t('sourceJdbcInvalid'));
  }else if(type==='SQLSERVER'){
   const tables=sqlServerTables(),fence=f.sqlServerFence.value.trim(),validName=/^[A-Za-z_][A-Za-z0-9_]{0,127}\.[A-Za-z_][A-Za-z0-9_]{0,127}$/;
   const names=[fence,...tables].map(name=>name.toLowerCase());
   f.sqlServerTables.setCustomValidity(tables.length>0&&tables.length<=200&&new Set(names).size===names.length&&tables.every(name=>validName.test(name))?'':t('sqlServerTableListInvalid'));
   f.sqlServerFence.setCustomValidity(validName.test(fence)?'':t('sqlServerTableListInvalid'));
   f.sqlServerUrl.setCustomValidity(f.sqlServerUrl.value.trim().startsWith('jdbc:sqlserver://')?'':t('sourceJdbcInvalid'));
   const lsn=f.sqlServerStartLsn.value.trim(),guid=f.sqlServerStartDatabaseGuid.value.trim();
   const validStart=!lsn&&!guid||/^(?:0x)?[0-9a-f]{20}$/i.test(lsn)&&/^[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}$/i.test(guid);
   f.sqlServerStartLsn.setCustomValidity(validStart?'':t('SQLSERVER_HISTORICAL_START_IDENTITY_REQUIRED'));
  }else if(!messageSource(type)){
   const names=catalogSnapshotProduct(type)?f.catalogSourceDatabases:['POSTGRESQL','OPENGAUSS','GAUSSDB','IBM_DB2','KINGBASE','DM','GBASE_8C','GBASE_8S','GREENPLUM','CLOUDBERRY','SAP_HANA'].includes(type)?f.pgSchemas:f.sourceDatabase,parts=names.value.split(',').map(name=>name.trim());
   names.setCustomValidity(parts.some(name=>!name)||new Set(parts).size!==parts.length?t('databaseListInvalid'):'');
   if(type==='MYSQL'){
    const gtid=f.mysqlStartGtidSet.value.trim();
    const observed=window.RivomeshConnections?.wizardSourceVersion();
    const version=observed?.expected||observed?.observed||'';
    const group=f.mysqlTopology.value==='GROUP_REPLICATION';
    const uuid='[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}';
    const interval=':[1-9][0-9]{0,18}(?:-[1-9][0-9]{0,18})?';
    const gtidPattern=group?new RegExp('^'+uuid+'(?:'+interval+')+(?:,'+uuid+'(?:'+interval+')+)*$','i')
      :new RegExp('^'+uuid+':1(?:-[1-9][0-9]{0,18})?$','i');
    f.mysqlGroupNodes.setCustomValidity(!group||mysqlGroupMembers(f.mysqlGroupNodes.value)?'':t('mysqlGroupNodesInvalid'));
    f.mysqlStartGtidSet.setCustomValidity(!gtid||gtidPattern.test(group?gtid.replace(/\s+/g,''):gtid)
      ?'':t(group?'MYSQL_HISTORICAL_GROUP_GTID_SET_INVALID':'MYSQL_HISTORICAL_GTID_PREFIX_REQUIRED'));
    if(gtid&&!/^8[.]4(?:[.][0-9]{1,3})?$/.test(version))
      f.mysqlStartGtidSet.setCustomValidity(t('MYSQL_HISTORICAL_START_UNSUPPORTED_PROFILE'));
   }
   if(['POSTGRESQL','OPENGAUSS','GAUSSDB','IBM_DB2','KINGBASE','DM','GBASE_8C','GBASE_8S','GREENPLUM','CLOUDBERRY','SAP_HANA'].includes(type)){
    const prefix={IBM_DB2:'jdbc:db2://',KINGBASE:'jdbc:kingbase8://',DM:'jdbc:dm://',SAP_HANA:'jdbc:sap://'}[type]||'jdbc:postgresql://';
    f.pgUrl.setCustomValidity(f.pgUrl.value.trim().startsWith(prefix)?'':t('sourceJdbcInvalid'));
    const [lsn,slot,system,timeline]=[f.pgStartLsn,f.pgStartSlot,f.pgStartSystemId,f.pgStartTimeline].map(field=>field.value.trim());
    const valid=[lsn,slot,system,timeline].every(value=>!value)
     ||/^[0-9a-f]{1,8}\/[0-9a-f]{1,8}$/i.test(lsn)&&/^[a-z0-9_]{1,63}$/.test(slot)
      &&/^[1-9][0-9]{0,19}$/.test(system)&&/^[1-9][0-9]{0,9}$/.test(timeline);
    f.pgStartLsn.setCustomValidity(valid?'':t('POSTGRESQL_HISTORICAL_START_SCOPE_INVALID'));
   }
  }
 }
 if(index===0&&catalogSnapshotProduct(wizardSource())){
  const type=wizardSource(),address=f.catalogSourceUrl.value.trim();
  f.catalogSourceUrl.setCustomValidity((providedFile(type)?Boolean(address):['CLICKHOUSE','HBASE','OPENSEARCH','QDRANT'].includes(type)?/^https?:\/\//.test(address):address.startsWith(
   {GBASE_8A:'jdbc:gbase://',HIVE:'jdbc:hive2://',MONGODB:'mongodb',APACHE_AGE:'jdbc:postgresql://',PARQUET:'parquet://local/'}[type]||'jdbc:mysql://'))?'':t('sourceJdbcInvalid'));
 }
 if(index===0&&gaussCapture){
  const cut=f.gaussStartLsn.value.trim(),cn=gaussMode.startsWith('CN_');
  const valid=cn?/^[1-9][0-9]{0,19}$/.test(cut)&&BigInt(cut)<=18446744073709551615n
   :/^[0-9a-f]{1,8}\/[0-9a-f]{1,8}$/i.test(cut)&&!/^0+\/0+$/.test(cut);
  const probe=window.RivomeshConnections?.wizardGaussSource(),slotName=f.gaussStartSlot.value.trim();
  const selected=probe?.slots?.find(slot=>slot.name===slotName),confirmed=cn?selected?.csn:selected?.lsn;
  const wrongSlot=!cn&&Object.hasOwn(probe?.slotProblems||{},slotName)&&probe.slotProblems[slotName]==='GAUSSDB_SLOT_PROBE_FOUND_CSN';
  f.gaussStartSlot.setCustomValidity(wrongSlot?t('GAUSSDB_CDC_SLOT_REQUIRES_LSN'):'');
  const normalizeLsn=value=>value.split('/').map(part=>parseInt(part,16)).join('/');
  const positionError=cut&&!valid?t(cn?'GAUSSDB_CDC_CSN_INVALID':'GAUSSDB_CDC_START_LSN_INVALID'):
   confirmed&&cut&&(cn?cut!==confirmed:normalizeLsn(cut)!==normalizeLsn(confirmed))
    ?cn?t('gaussCnInputPositionMismatch').replace('{csn}',confirmed)
      :t('GAUSSDB_CDC_START_SLOT_MISMATCH')+' · '+confirmed:'';
  f.gaussStartLsn.setCustomValidity(positionError);
  const tables=window.RivomeshConnections?.wizardSelectedTables();
  const simpleName=/^[a-z_][a-z0-9_]{0,62}$/;
  if(!tables||!Object.keys(tables).length||Object.entries(tables).some(([schema,names])=>
      !simpleName.test(schema)||names.some(name=>!simpleName.test(name)))){
   $('wizard-source-scope-error').textContent=t('gaussIncrementalTableSelection');
   return false;
  }
 }
 if(index===0){
  const selected=window.RivomeshConnections?.wizardSelectedTables();
  if(selected){
   const names=sourceDatabases();
   if(!names.length||names.some(name=>!selected[name]?.length)||names.length!==Object.keys(selected).length){
    $('wizard-source-scope-error').textContent=t('SOURCE_TABLE_SELECTION_INVALID');
    f.sourceScope.focus();
    return false;
   }
  }
 }
 if(index===1){
  if(!tableRoutesValid())return false;
  const historical=wizardSource()==='MYSQL'&&f.mysqlStartGtidSet.value.trim()?'MYSQL'
   :wizardSource()==='SQLSERVER'&&f.sqlServerStartLsn.value.trim()?'SQLSERVER'
   :wizardSource()==='POSTGRESQL'&&f.pgStartLsn.value.trim()?'POSTGRESQL'
   :wizardSource()==='ORACLE'&&f.oracleStartCut.value.trim()?'ORACLE':null;
  let localJournalMessage=null;
  for(const input of [f.targetType,...document.querySelectorAll('#extra-targets [data-field=product]')]){
   const card=input===f.targetType?null:input.closest('.target-settings');
   const mode=card?card.querySelector('[data-field=syncMode]'):f.syncMode;
   const dorisBaseline=input.value==='DORIS'&&mode.value==='INCREMENTAL_ONLY';
   const gbase8aBaseline=input.value==='GBASE_8A'&&mode.value==='INCREMENTAL_ONLY';
   const hiveBaseline=input.value==='HIVE'&&mode.value==='INCREMENTAL_ONLY';
   const root=card?card.querySelector('.messaging-settings'):$('primary-messaging');
   const clickHouseToggle=root.querySelector('[data-field=clickHouseUseBaseline]');
   const clickHouseBaseline=!clickHouseToggle.disabled&&clickHouseToggle.checked;
   const routes=card?card.querySelector('.table-routes'):$('primary-table-routes');
   const directRoute=routes.querySelector('[data-field=explicitTablesOnly]')?.checked&&routes.querySelectorAll('[data-table-route]').length===1;
   const error=historical&&(!messagingProduct(input.value)||mode.value!=='INCREMENTAL_ONLY')
    ?historical+'_HISTORICAL_START_UNSUPPORTED_PROFILE'
    :input.value==='GBASE_8S'&&sourceDatabases().length!==1?'GBASE8S_ONE_LOGGED_DATABASE_REQUIRED'
    :input.value==='APACHE_AGE'&&(sourceDatabases().length!==1||!/^[a-z][a-z0-9_]{0,30}$/.test((card?card.querySelector('.mapping-fields input')?.value:f.targetSchema.value)?.trim()||''))?'AGE_TARGET_GRAPH_NAME_REQUIRED'
    :(providedFile(input.value)||['OPENSEARCH','QDRANT','PARQUET'].includes(input.value))&&(sourceDatabases().length!==1
     ||!(providedFile(input.value)?/^[a-z][a-z0-9_]{0,30}$/:/^[a-z][a-z0-9]{0,30}$/).test((card?card.querySelector('.mapping-fields input')?.value:f.targetSchema.value)?.trim()||''))?(providedFile(input.value)?'SNAPSHOT_FILE':input.value)+'_TARGET_PREFIX_REQUIRED'
    :clickHouseBaseline&&!directRoute?'CLICKHOUSE_BACKUP_BASELINE_PROFILE_UNSUPPORTED'
    :gbase8aBaseline&&!directRoute?'GBASE8A_SEALED_EXPORT_PROFILE_UNSUPPORTED'
    :hiveBaseline&&!directRoute?'HIVE_HDFS_BASELINE_PROFILE_UNSUPPORTED'
    :dorisBaseline&&!directRoute?'DORIS_PARQUET_BASELINE_PROFILE_UNSUPPORTED':'';
   input.setCustomValidity(error?t(error):'');
   if((dorisBaseline||clickHouseBaseline||gbase8aBaseline||hiveBaseline)&&!directRoute)routes.open=true;
   if(error){
    $('create-error').textContent=t(error);
    input.closest('.connection-product-picker')?.querySelector('button').focus();
    return false;
   }
   if(dorisBaseline){
    const file=root.querySelector('[data-field=dorisBaselineFile]'),backend=root.querySelector('[data-field=dorisBaselineBackend]');
    const validFile=/^[A-Za-z0-9_]{1,64}\.parquet$/.test(file.value.trim());
    const validBackend=/^[1-9][0-9]*$/.test(backend.value.trim())&&Number.isSafeInteger(Number(backend.value));
    file.setCustomValidity(validFile?'':t('dorisBaselineFileInvalid'));
    backend.setCustomValidity(validBackend?'':t('dorisBaselineBackendInvalid'));
   }
   if(clickHouseBaseline){
    for(const name of ['clickHouseBaselineDatabase','clickHouseBaselineTable']){
     const field=root.querySelector('[data-field='+name+']');
     field.setCustomValidity(/^[A-Za-z0-9_]{1,128}$/.test(field.value.trim())?'':t('clickHouseBaselineIdentifierInvalid'));
    }
   }
   if(gbase8aBaseline){
    localJournalMessage='gbase8aBaselineLocalJournal';
    const file=root.querySelector('[data-field=gbase8aBaselineFile]'),digest=root.querySelector('[data-field=gbase8aBaselineSha256]');
    file.setCustomValidity(/^[A-Za-z0-9_]{1,64}\.psv$/.test(file.value.trim())?'':t('gbase8aBaselineFileInvalid'));
    digest.setCustomValidity(/^[a-f0-9]{64}$/i.test(digest.value.trim())?'':t('gbase8aBaselineShaInvalid'));
   }
   if(hiveBaseline){
    localJournalMessage='hiveBaselineLocalJournal';
    const metadata=card?card.querySelector('[data-field=metadataSchema]'):f.metadataSchema;
    const mappings=card?card.querySelectorAll('.mapping-fields input'):[f.targetSchema,...$('first-extra-mappings').querySelectorAll('input')];
    const namespaces=[metadata,...mappings,...routes.querySelectorAll('[data-field=targetNamespace]')].map(field=>field.value.trim());
    validateHiveBaselineFields(root,namespaces);
   }
  }
  f.journalMode.setCustomValidity(localJournalMessage&&(f.journalMode.value!=='LOCAL'||f.automaticFailover.checked)
   ?t(localJournalMessage):'');
  for(const input of $('step-1').querySelectorAll('[data-field=rocketmqControllerEndpoints]:enabled'))refreshRocketControllers(input.closest('.messaging-settings'));
 }
 for(const field of $('step-'+index).querySelectorAll('input,select,textarea')){
  if(field.checkValidity())continue;
  const details=field.closest('details');
  if(details)details.open=true;
  field.reportValidity();return false;
 }
 return true;
}
function renderFailureDiagnostic(card,sub){
 const phases=['TARGET_ACTIVATE','TARGET_PREPARE','TARGET_SNAPSHOT','JOURNAL_READ','NORMALIZE','PROJECT','RECONCILE','TARGET_APPLY','JOURNAL_ACK'],phase=phases.includes(sub.failurePhase)?sub.failurePhase:'UNKNOWN';
 card.append(text('p',t('failurePhase')+': '+t('failurePhase_'+phase),'subtle'));
 if(/^[1-9][0-9]*$/.test(String(sub.failedSequence||'')))card.append(text('p',t('failedSequence')+': '+sub.failedSequence,'subtle'));
 const hint=['TARGET_ACTIVATE','TARGET_PREPARE','TARGET_SNAPSHOT','TARGET_APPLY','RECONCILE','PROJECT'].includes(phase)?phase:'UNKNOWN';card.append(text('p',t('recoveryHint_'+hint),'callout'));
 if(sub.failureDiagnosticProblem)card.append(text('p',t('FAILURE_DIAGNOSTIC_UNAVAILABLE'),'error'));
}
Object.assign(messages.zh,{
 deliveryTiming:'上次提交至目标确认',deliveryTimingHistorical:'历史确认样本',
 deliveryTimingUnavailable:'暂无可核验样本',deliveryTimingClockSkew:'源库和 Worker 的时钟存在偏差，请检查时间同步',
 deliveryTimingMilliseconds:'毫秒',deliveryTimingSequence:'事务序号'
});
Object.assign(messages.en,{
 deliveryTiming:'Last commit-to-confirmation delay',deliveryTimingHistorical:'Historical confirmation sample',
 deliveryTimingUnavailable:'No verifiable sample yet',deliveryTimingClockSkew:'Check clock synchronization between the source and Worker',
 deliveryTimingMilliseconds:'ms',deliveryTimingSequence:'Transaction sequence'
});
function renderDeliveryTiming(card,task,sub){
 const sample=sub.lastDeliveryTiming;
 if(!sample||!task.statusAvailable)return;
 const historical=task.workerState!=='RUNNING'||task.status.run_state!=='RUNNING'
  ||sub.state!=='RUNNING'||sub.errorCode||sub.pendingTransactions!=='0';
 const caption=t(historical?'deliveryTimingHistorical':'deliveryTiming');
 let detail=t('deliveryTimingUnavailable');
 if(sample.state==='CLOCK_SKEW')detail=t('deliveryTimingClockSkew');
 if(sample.state==='OBSERVED'&&typeof sample.millis==='string'&&/^(0|[1-9][0-9]{0,15})$/.test(sample.millis)
  &&typeof sample.sequence==='string'&&/^[1-9][0-9]{0,18}$/.test(sample.sequence)){
  const observed=new Date(sample.targetCommitObservedAt);
  if(Number.isFinite(observed.getTime()))
   detail=sample.millis+' '+t('deliveryTimingMilliseconds')+' · '+t('deliveryTimingSequence')+' '+sample.sequence
    +' · '+observed.toLocaleString();
 }
 const label=text('p',caption+' · '+detail,'subtle');label.dataset.deliveryTiming='';card.append(label);
}
function appendMaterializedReceipt(card,task,sub,destination,pending){
 const supported=['CLICKHOUSE','DORIS','HIVE','ACTIVEMQ_ARTEMIS','ACTIVEMQ_CLASSIC','ROCKETMQ','REDIS_STREAMS','NATS_JETSTREAM','PULSAR'].includes(destination?.product)
  ||destination?.product==='RABBITMQ'&&destination.rabbitReceiptReviewAvailable===true;
 if(!supported||task.formatVersion!==1||task.statusAvailable===false
  ||task.desired!=='PAUSED'||task.status?.run_state!=='PAUSED'||sub.failurePhase!=='TARGET_APPLY'
  ||!session?.recoveryReview||!can('TASK_CONFIG')||!Number.isSafeInteger(sub.errorGeneration)||sub.errorGeneration<1)return;
 const check=text('button',t('reviewMaterializedReceipt'),'quiet'),result=text('div');
 check.dataset.materializedReceiptReview=sub.id;check.disabled=pending;result.setAttribute('aria-live','polite');
 const sameScope=()=>{
  const current=latest.tasks.find(item=>item.id===task.id);
  return card.isConnected&&current?.revision===task.revision&&can('TASK_CONFIG');
 };
 check.onclick=async()=>{
  if(check.disabled||!sameScope())return;
  check.disabled=true;result.replaceChildren();
  try{
   const receipt=await api('/tasks/'+encodeURIComponent(task.id)+'/destination-receipt',{
    method:'POST',headers:{'Content-Type':'application/json'},
    body:JSON.stringify({expectedRevision:task.revision,subscriptionId:sub.id,errorGeneration:sub.errorGeneration})});
   if(!sameScope())return;
   if(receipt?.status!=='PRECEDING_RECEIPT_VERIFIED'||receipt.target!==sub.id||receipt.product!==destination.product
    ||receipt.errorGeneration!==String(sub.errorGeneration)||!/^[0-9a-f]{64}$/.test(receipt.nativeReceiptSha256||'')
    ||!/^[1-9][0-9]{0,18}$/.test(receipt.acknowledgedSequence||''))throw new Error(t('receiptMismatch'));
   result.append(text('p',t('materializedReceiptVerified')),text('p',t('materializedReceiptSequence')+' · '+receipt.acknowledgedSequence),
    text('p',t('materializedReceiptDigest')+' · '+receipt.nativeReceiptSha256));
   if(receipt.deliveryAttempt==='REJECTED_BEFORE_SEND')result.append(text('p',t('publicationRejectedBeforeSend')));
   if(receipt.deliveryAttempt==='SEND_ATTEMPTED')result.append(text('p',t('publicationSendAttempted'),'warning'));
   if(receipt.deliveryAttempt==='IDLE')result.append(text('p',t('publicationNoAttemptEvidence'),'warning'));
  }catch(error){if(sameScope())result.append(text('p',error.message,'error'));}
  finally{check.disabled=false;}
 };
 card.append(check,result);
}
function renderSubscriptions(root,task,pending){
 const subscriptions=task.status.subscriptions||[];
 if(!subscriptions.length)return;
 const list=text('section','','subscription-list');list.append(text('h2',t('subscriptions')));
 if(!subscriptions.some(sub=>sub.id===selectedDestination))selectedDestination='';
 if(subscriptions.length>1){
  const label=text('label'),select=text('select');select.id='destination-filter';
  label.append(text('span',t('targetInstances')),select);
  const all=text('option',t('allTargets'));all.value='';select.append(all);
  for(const sub of subscriptions){const option=text('option',sub.id);option.value=sub.id;select.append(option);}
  select.value=selectedDestination;
  select.onchange=()=>{selectedDestination=select.value;renderDetail(task);$('destination-filter')?.focus();};
  list.append(label);
 }
 subscriptions.filter(sub=>!selectedDestination||sub.id===selectedDestination).forEach(sub=>{
  const card=text('article','','subscription-card'),title=text('div');
  title.append(text('strong',sub.id),badge(sub.state==='RUNNING'&&sub.errorCode?'RETRYING':sub.state));
  const history=taskMetricsButton(task,sub.id);if(history)title.append(history);
  card.append(title);
  const destination=task.destinations?.find(output=>output.id===sub.id);
  if(destination){
   card.append(text('p',destination.product+' · '+t(destination.consistency),'subtle'));
   if(destination.resource)card.append(text('p',t('physicalResource')+': '+destination.resource));
   if(!destination.explicitTablesOnly)Object.entries(destination.mappings||{}).forEach(([source,target])=>card.append(text('p',source+' → '+target,'subtle')));
   for(const route of destination.tableRoutes||[])card.append(text('p',tableRouteLabel(route),'subtle'));
  }
  if(sub.syncMode==='SNAPSHOT_ONLY'){
   card.append(text('p',t('mode_SNAPSHOT_ONLY'),'subtle'));
  }else if(sub.safeCoveredSequence!=null){
   card.append(text('p',t('safeCoveredSequence')+': '+sub.safeCoveredSequence+' / '+(task.status.captured_sequence??'—')),
    text('p',t(['SQL_COMMITTED','DOCUMENT_COMMITTED','KEY_VALUE_COMMITTED'].includes(sub.progressSemantics)?'contiguousAppliedSequence':'contiguousDeliveredSequence')+': '+sub.contiguousDeliveredSequence),
    text('p',t('progress_'+sub.progressSemantics),'subtle'));
   if(sub.firstSkippedSequence!=null)card.append(text('p',t('firstSkippedSequence')+': '+sub.firstSkippedSequence,'subtle'));
   if(sub.firstSourceExclusionAfterSequence!=null)card.append(text('p',t('firstSourceExclusion')+' · '+sub.firstSourceExclusionAfterSequence,'error'));
  }else card.append(text('p',t('acknowledged')+': '+sub.acknowledged+' / '+(task.status.lastSequence??'—')));
  if(sub.syncMode!=='SNAPSHOT_ONLY'&&task.statusAvailable&&typeof sub.pendingTransactions==='string'&&/^(0|[1-9][0-9]{0,18})$/.test(sub.pendingTransactions))
   card.append(text('p',t('targetBacklog')+' · '+sub.pendingTransactions,'subtle'));
  if(sub.syncMode!=='SNAPSHOT_ONLY')renderDeliveryTiming(card,task,sub);
  if(sub.syncMode==='INCREMENTAL_ONLY'){
   card.append(text('p',t('mode_INCREMENTAL_ONLY'),'subtle'));
   const start=sub.startPosition?.payload;
   const nativePosition=start?.gtidSet||start?.lsn||start?.scn;
   if(typeof nativePosition==='string')card.append(text('p',t('targetStartPosition')+' · '+nativePosition,'subtle'));
   if(typeof sub.excludedBeforeStartThrough==='string'&&sub.excludedBeforeStartThrough!=='0')
    card.append(text('p',t('targetBeforeStart')+' · '+sub.excludedBeforeStartThrough,'subtle'));
  }
  if(Number(task.status.table_count)>0&&(sub.syncMode!=='INCREMENTAL_ONLY'||['MYSQL','POSTGRESQL','SQLSERVER','GAUSS','OPENGAUSS','KINGBASE','GBASE_8A','GBASE_8C','OCEANBASE','DORIS'].includes(destination?.product)))
   card.append(text('p',t(sub.syncMode==='INCREMENTAL_ONLY'?'targetBaselineAcknowledged':'snapshotAcknowledged')+': '+(task.status.snapshotAcknowledgments?.[sub.id]||0)+' / '+task.status.table_count));
  if(sub.errorCode)card.append(text('p',explain(sub.errorCode),sub.state==='PAUSED'?'error':'subtle'));
  if(sub.state==='PAUSED'){
   renderFailureDiagnostic(card,sub);renderFailureActions(card,task,sub,pending);
   if(destination?.product==='KAFKA'&&task.formatVersion===1&&task.statusAvailable
    &&task.desired==='PAUSED'&&task.status.run_state==='PAUSED'&&sub.failurePhase==='TARGET_APPLY'
    &&(session?.taskControlScope==='GLOBAL'||session?.ratisTaskCommands)&&session.recoveryReview&&can('TASK_CONFIG')
    &&Number.isSafeInteger(sub.errorGeneration)&&sub.errorGeneration>=0){
    const review=text('button',t('review_kafka_receipts'),'quiet');
    review.dataset.kafkaReceiptReview=sub.id;review.disabled=pending;
    review.onclick=()=>{review.disabled=true;command(task,'REVIEW_KAFKA_RECEIPTS',sub);};
    card.append(review);
   }
   appendMaterializedReceipt(card,task,sub,destination,pending);
   const button=text('button',t('resume_target'));button.disabled=!can('TASK_CONTROL')||pending;
   button.onclick=()=>command(task,'RESUME_TARGET',sub);card.append(button);
  }
  list.append(card);
 });
 root.append(list);
}
Object.assign(messages.zh,{automaticFailover:'启用任务自动接管',automaticFailoverHelp:'候选执行节点需配置同一数据复制组。保留控制与数据多数派时，任务可从原位点迁移。',
 localPause:'暂停任务',
 AUTOMATIC_FAILOVER_RATIS_REQUIRED:'自动接管需要启用 Ratis 跨节点任务命令的执行节点。',
 AUTOMATIC_FAILOVER_PROFILE_UNSUPPORTED:'自动接管适用于本地复制日志的 MySQL → PostgreSQL 全量加增量任务。',
 AUTOMATIC_FAILOVER_PROFILE_IMMUTABLE:'自动接管选项在创建任务时确定。'});
Object.assign(messages.en,{automaticFailover:'Enable automatic task failover',automaticFailoverHelp:'Eligible executors need the same data replication group. Control and data quorums allow the task to resume at its original checkpoint.',
 localPause:'Pause task',
 AUTOMATIC_FAILOVER_RATIS_REQUIRED:'Automatic failover requires a Ratis executor with routed task commands.',
 AUTOMATIC_FAILOVER_PROFILE_UNSUPPORTED:'Automatic failover requires a MySQL to PostgreSQL snapshot and CDC task with a replicated local journal.',
 AUTOMATIC_FAILOVER_PROFILE_IMMUTABLE:'The automatic failover setting is selected when the task is created.'});
Object.assign(messages.zh,{pgHistoricalStart:'指定 PostgreSQL 起点',pgHistoricalHint:'使用专用 pgoutput 槽当前确认的 LSN。适用于仅增量的消息目标。',
 pgStartLsn:'起点 LSN',pgStartSlot:'专用复制槽',pgStartSystemId:'系统标识',pgStartTimeline:'时间线',
 POSTGRESQL_HISTORICAL_START_SCOPE_INVALID:'请同时填写有效的 LSN、复制槽、系统标识和时间线。',
 POSTGRESQL_HISTORICAL_START_UNSUPPORTED_PROFILE:'指定 LSN 的任务只能使用仅增量消息目标。',
 POSTGRESQL_HISTORICAL_START_LINEAGE_CHANGED:'源库系统标识或时间线与指定起点不符。',
 POSTGRESQL_HISTORICAL_START_NOT_RETAINED:'指定 LSN 已早于复制槽保留的确认位置。',
 POSTGRESQL_HISTORICAL_START_NOT_CONFIRMED:'指定 LSN 必须等于专用复制槽当前的确认位置。',
 POSTGRESQL_SLOT_ALREADY_ASSIGNED:'指定的逻辑复制槽已由其他任务使用。',
 POSTGRESQL_HISTORICAL_SLOT_REQUIRED:'源库缺少指定的专用逻辑复制槽。'});
Object.assign(messages.en,{pgHistoricalStart:'Specify a PostgreSQL start position',pgHistoricalHint:'Use the confirmed LSN of a dedicated pgoutput slot with incremental-only messaging destinations.',
 pgStartLsn:'Start LSN',pgStartSlot:'Dedicated replication slot',pgStartSystemId:'System identifier',pgStartTimeline:'Timeline',
 POSTGRESQL_HISTORICAL_START_SCOPE_INVALID:'Enter a valid LSN, slot, system identifier, and timeline.',
 POSTGRESQL_HISTORICAL_START_UNSUPPORTED_PROFILE:'An explicit LSN requires incremental-only messaging destinations.',
 POSTGRESQL_HISTORICAL_START_LINEAGE_CHANGED:'The PostgreSQL system or timeline differs from the configured start.',
 POSTGRESQL_HISTORICAL_START_NOT_RETAINED:'The slot has already confirmed changes beyond the requested LSN.',
 POSTGRESQL_HISTORICAL_START_NOT_CONFIRMED:'The requested LSN must equal the dedicated slot’s current confirmed position.',
 POSTGRESQL_SLOT_ALREADY_ASSIGNED:'The dedicated logical slot already belongs to another task.',
 POSTGRESQL_HISTORICAL_SLOT_REQUIRED:'The configured dedicated logical slot is missing.'});
$('create-form').addEventListener('change',updateAutomaticFailover);
$('create-form').addEventListener('change',clearWizardErrors);
$('create-form').addEventListener('input',clearWizardErrors);
$('create-form').elements.journalMode.onchange=journalMode;$('add-target').onclick=addTarget;
$('create-form').elements.targetType.onchange=()=>{$('create-form').elements.targetUrl.value=defaultUrl($('create-form').elements.targetType.value);targetMode();window.RivomeshConnections?.syncWizard();updateAutomaticFailover();};
$('create-form').elements.sourceType.onchange=wizardMode;
$('create-form').elements.gaussSourceProfile.onchange=()=>{
 clearWizardErrors();wizardMode();
};
$('create-form').elements.gaussStartSlot.oninput=()=>applyGaussSlot(true);
$('create-form').elements.gaussReplicationPort.oninput=event=>updateGaussCnGuide(event.target.form.elements);
installGaussCnCopies();
for(const button of gaussFieldHelpButtons)button.onclick=()=>{
 const panel=$('gauss-field-help'),field=button.dataset.gaussFieldHelp;
 renderGaussFieldHelp(panel.dataset.field===field?null:field);
 if(!panel.hidden)panel.scrollIntoView?.({block:'nearest'});
};
$('create-form').elements.gaussStartLsn.addEventListener('input',event=>{
 delete event.target.dataset.autoPosition;
 $('create-form').elements.gaussDedicatedSlot.checked=false;
});
$('create-form').addEventListener('wizard-gauss-probe',()=>{
 gaussSourceFields();
 if(wizardSource()==='GAUSSDB'){applyGaussSlot();targetMode();}
});
$('wizard-reload-gauss-source').onclick=()=>window.RivomeshConnections?.loadWizardGaussSource(true);
$('wizard-check-gauss-source').onclick=()=>window.RivomeshConnections?.checkWizardSource();
$('gauss-provision-slot').onclick=()=>window.RivomeshConnections?.provisionGaussSlot();
$('gauss-manual-slot').onclick=()=>{
 renderGaussFieldHelp('slot');
 $('gauss-field-help').scrollIntoView?.({block:'nearest'});
};
$('create-form').addEventListener('wizard-gauss-provision',()=>renderGaussProvision(true));
$('create-form').elements.sourceScope.onchange=()=>{clearWizardErrors();window.RivomeshConnections?.changeWizardScope();};
$('create-form').elements.kafkaSourceSecurity.onchange=()=>kafkaSourceCredentials($('create-form').elements);
$('create-form').elements.mysqlTopology.onchange=()=>{sourceMode();window.RivomeshConnections?.syncWizard();};
for(const name of ['sourceDatabase','pgSchemas','pgUrl','pgStartLsn','gaussStartLsn','oracleTables','oracleRootUrl','oraclePdbUrl','sqlServerTables','sqlServerFence','sqlServerUrl'])
 $('create-form').elements[name].oninput=e=>e.target.setCustomValidity('');


Object.assign(messages.zh,{targetInstances:'目标实例',journalUsageHelp:'逻辑负载包含日志、快照、无主键身份和标准化预留；物理磁盘、索引及 WAL 空间另外计算。',DDL_PLAN_REQUIRED:'源端遇到 DDL，需要结构演进计划；普通恢复不会跳过它。',DESTINATION_ALREADY_OWNED:'目标表已被其他任务或目标订阅占用。请检查地址别名和映射，先完成迁移计划。',TARGET_TABLE_MISSING_REBUILD_REQUIRED:'已同步目标表丢失，需要重建计划，不能从旧断点自动建空表继续。',TARGET_SNAPSHOT_INCOMPLETE:'目标全量尚未完成。',INDEX_CONVERSION_REQUIRES_PLAN:'该索引需要单独转换计划，未静默省略。'});
Object.assign(messages.en,{targetInstances:'Target instances',journalUsageHelp:'Logical payload includes events, snapshots, keyless identities and normalization reservations. Physical disk, indexes and WAL need additional space.',DDL_PLAN_REQUIRED:'Source DDL needs a schema-evolution plan; ordinary resume does not skip it.',DESTINATION_ALREADY_OWNED:'Another pipeline/subscription owns this target table. Check URL aliases/mappings and create a migration plan.',TARGET_TABLE_MISSING_REBUILD_REQUIRED:'An initialized target table is missing. A rebuild plan is required; resuming into an empty replacement is unsafe.',TARGET_SNAPSHOT_INCOMPLETE:'The target snapshot is not complete.',INDEX_CONVERSION_REQUIRES_PLAN:'This index needs a conversion plan; it was not silently omitted.'});
Object.assign(messages.zh,{TARGET_SNAPSHOT:'目标全量投递中',sourceSnapshotRows:'源快照行数',snapshotAcknowledged:'已确认源快照',sourceSnapshotHelp:'这里显示源快照准备进度；各目标的全量确认另列。消息确认不代表下游消费完成。',TRANSACTION_EXCEEDS_JOURNAL_QUOTA:'单个事务及标准化空间超过日志配额。停止 Worker、扩容并重载配置后，按当前错误版本恢复。源断点未跳过。',JOURNAL_WORKSPACE_REQUIRES_QUOTA_PLAN:'快照、身份或旧日志的标准化空间不足，需要扩容计划。不要删除日志或快照分片。',BROKER_IDENTITY_CHANGED:'连接到了不同的 Broker 集群，不能沿用原断点。请恢复正确入口或制定重建计划。',KAFKA_AUTO_CREATION_MUST_BE_DISABLED:'请在全部 Kafka Broker 关闭自动建 Topic，并允许读取该配置；服务仍可显式首次创建。'});
Object.assign(messages.en,{TARGET_SNAPSHOT:'Delivering snapshots',sourceSnapshotRows:'Source snapshot rows',snapshotAcknowledged:'Source snapshots confirmed',sourceSnapshotHelp:'This shows source snapshot preparation. Each destination reports its own confirmations; message confirmation is not consumer completion.',TRANSACTION_EXCEEDS_JOURNAL_QUOTA:'One transaction and its workspace exceed the journal quota. Stop workers, expand/reload configuration, and resume the current error generation. The source position was not skipped.',JOURNAL_WORKSPACE_REQUIRES_QUOTA_PLAN:'Snapshot, identity or old-log normalization needs a capacity plan. Do not delete journal/snapshot parts.',BROKER_IDENTITY_CHANGED:'A different broker cluster was reached. Restore the correct endpoint or create a rebuild plan before reusing checkpoints.',KAFKA_AUTO_CREATION_MUST_BE_DISABLED:'Disable automatic topic creation on every Kafka broker and allow reading that configuration. Explicit first-time creation remains available.'});
$('task-filter').addEventListener('submit',event=>{
 event.preventDefault();
 const fields=event.currentTarget.elements;
 applyTaskFilters({q:fields.q.value.trim(),desired:fields.desired.value,archive:fields.archive.value,
  ...(globalTasks()?{ownerNodeId:fields.ownerNodeId.value.trim()}:{})});
});
$('clear-task-filter').onclick=()=>{
 $('task-filter').reset();applyTaskFilters({archive:'ACTIVE'});
};
$('nodes-nav').onclick=()=>{if(!can('ACCOUNT_ADMIN'))return;view('nodes');loadNodes();};$('nodes-reload').onclick=()=>{loadNodes('');window.RivomeshVoters?.load();};$('nodes-next').onclick=()=>{if(nodePage?.next)loadNodes(nodePage.next);};$('tasks-nav').onclick=showTaskList;$('connections-nav').onclick=()=>{if(can('ACCOUNT_ADMIN')||session?.connectionStatusAvailable)view('connections');};$('adapters-nav').onclick=()=>view('adapters');
$('cluster-task-catalog').addEventListener('toggle',()=>{if($('cluster-task-catalog').open&&!clusterTaskPage)loadClusterTasks();});
$('cluster-task-lookup').oninput=()=>{clusterTaskOpenTicket++;$('cluster-task-lookup-result').textContent='';};
$('cluster-task-lookup').onsubmit=event=>{
 event.preventDefault();
 if(!routedTaskCatalogEnabled())return;
 const id=event.currentTarget.elements.taskId.value.trim();
 const result=$('cluster-task-lookup-result');
 if(!/^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$/.test(id)){result.textContent=t('ratisTaskLookupInvalid');return;}
 result.textContent=t('pending');
 openRatisTask(id,message=>{result.textContent=message;});
};
$('cluster-task-refresh').onclick=()=>loadClusterTasks();
$('cluster-task-next').onclick=()=>{if(clusterTaskPage?.next)loadClusterTasks(clusterTaskPage.next);};

function loadOrganizationLogin(){
 return fetch('/auth/oidc/available',{credentials:'omit'})
  .then(response=>response.ok?response.json():null)
  .then(profile=>$('login-oidc').classList.toggle('hidden',profile?.enabled!==true))
  .catch(()=>{});
}
setInterval(pollConsole,3000);
document.addEventListener('visibilitychange',pollConsole);

let activitySession,lastActivitySent=0;
function observeBrowserActivity(event){
 if(!event.isTrusted||event.repeat||document.hidden||!session?.csrfToken)return;
 const now=performance.now(),token=session.csrfToken;
 if(activitySession===token&&now-lastActivitySent<10000)return;
 activitySession=token;lastActivitySent=now;
 api('/session/activity',{method:'POST'}).catch(()=>{});
}
document.addEventListener('pointerdown',observeBrowserActivity,{passive:true});
document.addEventListener('keydown',observeBrowserActivity);


$('import-task').onclick=()=>{if(can('TASK_CREATE'))$('import-file').click();};
$('import-file').addEventListener('change',async e=>{const file=e.target.files[0];if(!file||!can('TASK_CREATE'))return;const generation=sessionGeneration;try{if(file.size>512*1024)throw new Error(lang==='zh'?'配置文件不能超过 512 KiB':'Configuration exceeds 512 KiB');const placement=ownerSelection(),yaml=await file.text();if(generation!==sessionGeneration||!can('TASK_CREATE'))return;const task=await api('/tasks',{method:'POST',headers:{'Content-Type':'application/json','X-Request-ID':requestId()},body:JSON.stringify({yaml,...placement})});selected=task.id||task.taskId;clearTaskPages();notifyPlacement(task);await refresh();}catch(error){if(generation===sessionGeneration)notify(error.message);}finally{e.target.value='';}});
for(const [source,target] of [['task-auto-placement','create-auto-placement'],['create-auto-placement','task-auto-placement']]){
 $(source).onchange=()=>{$(target).checked=$(source).checked;renderOwners();};
}
$('task-owner').addEventListener('input',()=>{$('create-owner').value=$('task-owner').value;});$('create-owner').addEventListener('input',()=>{$('task-owner').value=$('create-owner').value;});$('owners-reload').onclick=()=>loadOwners('');$('owners-more').onclick=()=>{if(ownerNext)loadOwners(ownerNext);};$('tasks-first').onclick=()=>taskPage('first');$('tasks-previous').onclick=()=>taskPage('previous');$('tasks-next').onclick=()=>taskPage('next');

Object.assign(messages.zh,{TARGET_CONNECTION_RETRY:'目标连接暂不可用，保留断点并自动重试；无需手动恢复。'});
Object.assign(messages.en,{TARGET_CONNECTION_RETRY:'Destination connection is temporarily unavailable. Checkpoints are retained and retry is automatic.'});

Object.assign(messages.zh,{pulsarListenerName:'Pulsar 监听器名称（可选）',PULSAR_LISTENER_NAME_INVALID:'请输入 Broker 已配置的 Pulsar 监听器名称。',messageTopic:'专用 Topic',messageToken:'访问令牌（NATS / Pulsar，可选）',pulsarAdmin:'Pulsar 管理 API 地址',pulsarCluster:'Pulsar 集群名称',pulsarCopies:'BookKeeper 最少确认副本数',PULSAR_TOPIC_CONFIGURATION_REQUIRES_PLAN:'Pulsar 持久化、副本、过期或保留策略不符，需要配置计划。',PULSAR_AUTO_CREATION_MUST_BE_DISABLED:'请在所有 Broker 和命名空间关闭自动创建 Topic，避免历史丢失后被误建空。'});
Object.assign(messages.en,{pulsarListenerName:'Pulsar listener name (optional)',PULSAR_LISTENER_NAME_INVALID:'Use a listener name configured on the Pulsar broker.',messageTopic:'Dedicated topic',messageToken:'NATS / Pulsar token (optional)',pulsarAdmin:'Pulsar admin API URL',pulsarCluster:'Pulsar cluster name',pulsarCopies:'Minimum BookKeeper ACK copies',PULSAR_TOPIC_CONFIGURATION_REQUIRES_PLAN:'Pulsar persistence, copies, expiration or retention differs; review the configuration.',PULSAR_AUTO_CREATION_MUST_BE_DISABLED:'Disable topic auto-creation on every broker and namespace to prevent empty recreation after loss.'});

Object.assign(messages.zh,{physicalResource:'物理 Topic / Stream',TRANSACTIONAL:'数据与断点在本目标事务中提交',AT_LEAST_ONCE_EVENTS:'确认后至少一次；下游需去重并确认业务完成'});
Object.assign(messages.en,{physicalResource:'Physical topic / stream',TRANSACTIONAL:'Data and checkpoint commit in this destination transaction',AT_LEAST_ONCE_EVENTS:'Confirmed at-least-once; downstream deduplication and business completion required'});

Object.assign(messages.zh,{
 rocketControllerEndpoints:'全部 RocketMQ Controller 地址（可选，逗号分隔）',
 ROCKETMQ_CONTROLLER_ENDPOINTS_INVALID:'填写带端口的 rocketmq://地址，最多五个且不能重复。',
 ROCKETMQ_CONTROLLER_ROUTE_RETRY:'正在等待 Controller 多数派、NameServer 主节点和至少两个同步副本。请核对是否填齐了 Controller 通告的地址。',
 ROCKETMQ_CONTROLLER_POLICY_REQUIRES_PLAN:'RocketMQ Controller 复制或选主策略不符合当前档案，请核对三个副本。',
 ROCKETMQ_CONTROLLER_TOPIC_METADATA_PENDING:'正在等待当前代次主题的单队列配置同步到所有活跃同步副本。',
 ROCKETMQ_CONTROLLER_RECEIPT_RETRY:'尚未核实原生回执，保持原投递进度并重试。',
 rocketBroker:'RocketMQ Broker 名称',rocketCluster:'RocketMQ 集群名称',rocketTopicPrefix:'专用 Topic 前缀（自动追加任务代次标识）',rocketRetention:'要求的最短历史保留小时数',ROCKETMQ_SYNCHRONOUS_DISK_REQUIRED:'Broker 必须同步刷盘并关闭暂存池。',ROCKETMQ_RETENTION_REQUIRES_PLAN:'历史保留或强制清理配置不符合要求，请检查恢复计划。'});
Object.assign(messages.en,{
 rocketControllerEndpoints:'All RocketMQ Controller URLs (optional, comma-separated)',
 ROCKETMQ_CONTROLLER_ENDPOINTS_INVALID:'Enter up to five distinct rocketmq:// addresses with explicit ports.',
 ROCKETMQ_CONTROLLER_ROUTE_RETRY:'Waiting for a Controller majority, the NameServer master route and two synchronized replicas. Check that every advertised Controller address is configured.',
 ROCKETMQ_CONTROLLER_POLICY_REQUIRES_PLAN:'The RocketMQ Controller election or replica policy differs from the supported three-member profile.',
 ROCKETMQ_CONTROLLER_TOPIC_METADATA_PENDING:'Waiting for this generation’s one-queue topic metadata on all live in-sync replicas.',
 ROCKETMQ_CONTROLLER_RECEIPT_RETRY:'The native receipt is unverified. Publication will retry from the previous confirmation.',
 rocketBroker:'RocketMQ broker name',rocketCluster:'RocketMQ cluster name',rocketTopicPrefix:'Dedicated topic prefix (generation suffix added)',rocketRetention:'Minimum required retention hours',ROCKETMQ_SYNCHRONOUS_DISK_REQUIRED:'Broker must use synchronous disk flush and disable the transient pool.',ROCKETMQ_RETENTION_REQUIRES_PLAN:'Retention or forced cleanup does not meet the recovery plan.'});

Object.assign(messages.zh,{rocketHelp:'RocketMQ 使用可信网络内的原生 TCP。默认单 Broker 保存一份同步刷盘副本；填写受信 Controller 地址可启用三个 Broker 副本、至少两个在线同步副本的模式。下游按事件 ID 去重。'});
Object.assign(messages.en,{rocketHelp:'RocketMQ uses native TCP on a trusted network. The default broker uses one synchronous disk copy. Trusted Controller URLs enable the three-broker profile with at least two live synchronized copies. Consumers deduplicate event IDs.'});

Object.assign(messages.zh,{ROLE_VIEWER:'只读查看',ROLE_OPERATOR:'任务运维',ROLE_ADMIN:'管理员',FORBIDDEN:'当前账号没有执行此操作的权限。'});
Object.assign(messages.en,{ROLE_VIEWER:'Viewer',ROLE_OPERATOR:'Operator',ROLE_ADMIN:'Administrator',FORBIDDEN:'Your account does not have permission for this operation.'});

Object.assign(messages.zh,{SESSION_CHANGED:'登录状态已改变，已忽略旧请求。'});Object.assign(messages.en,{SESSION_CHANGED:'Session changed; the previous request was ignored.'});

Object.assign(messages.zh,{REQUEST_IDENTITY_CHANGED:'该请求标识属于另一身份或角色，请刷新并使用新的请求标识。'});Object.assign(messages.en,{REQUEST_IDENTITY_CHANGED:'This request ID belongs to a different identity or role; refresh and use a new request ID.'});

Object.assign(messages.zh,{createdBy:'配置创建者'});Object.assign(messages.en,{createdBy:'Configuration created by'});

Object.assign(messages.zh,{PULSAR_ADMIN_TIMEOUT:'Pulsar 管理请求在客户端超时，请检查网络、Broker 负载和资源；这不表示收到 HTTP 500。',PULSAR_ADMIN_CONNECT_RETRY:'Pulsar 管理连接未建立，正在重试，请检查地址、网络和服务状态。'});
Object.assign(messages.en,{PULSAR_ADMIN_TIMEOUT:'Pulsar admin request timed out at the client. Check network, broker load and resources; this does not imply an HTTP 500 response.',PULSAR_ADMIN_CONNECT_RETRY:'Pulsar admin connection failed and is retrying. Check endpoint, network and service state.'});
Object.assign(messages.zh,{PUBLICATION_TRANSPORT_UPGRADE_REQUIRES_PLAN:'已投递目标缺少原生确认回执，需要迁移或重建计划；不能清空回执后继续。',ROCKETMQ_CONFIRMED_HISTORY_MISSING_REBUILD_REQUIRED:'已确认消息不存在，请核验目标备份/保留策略并制定重建计划。',ROCKETMQ_CONFIRMED_HISTORY_CHANGED_REBUILD_REQUIRED:'已确认消息的位置或内容改变，目标可能回退或被替换，需要重建核验。',ROCKETMQ_PROGRESS_INVALID:'原生回执格式或目标绑定不符，请核验版本和元数据。',PUBLICATION_TRANSPORT_PROGRESS_CHANGED:'原生回执发生并发改变，请核验 Worker 租约和元数据。'});
Object.assign(messages.en,{PUBLICATION_TRANSPORT_UPGRADE_REQUIRES_PLAN:'An established destination lacks native confirmation receipts. A migration/rebuild plan is required; do not clear receipts to continue.',ROCKETMQ_CONFIRMED_HISTORY_MISSING_REBUILD_REQUIRED:'A confirmed message is missing. Verify backup/retention and create a rebuild plan.',ROCKETMQ_CONFIRMED_HISTORY_CHANGED_REBUILD_REQUIRED:'Confirmed message position or content changed. Verify destination rollback/replacement before rebuilding.',ROCKETMQ_PROGRESS_INVALID:'Native receipt format or resource binding differs; verify version and metadata.',PUBLICATION_TRANSPORT_PROGRESS_CHANGED:'Native receipts changed concurrently; verify worker leases and metadata.'});

Object.assign(messages.zh,{artemisQueuePrefix:'保留历史队列前缀（自动追加任务代次标识）',artemisBrokerName:'Broker 名称（可选校验）',artemisCopies:'本地同步存储副本数',artemisHelp:'首批 Artemis 配置：单入口 Core 协议、持久非破坏队列、同步提交；消费确认仍保留历史。需要管理权限并使用临时管理回复通道。下游需去重并按协议核对完成；集群/TLS 尚待验收。',ARTEMIS_CONFIRMED_HISTORY_MISSING_REBUILD_REQUIRED:'最后确认消息缺失，目标可能还原了旧备份；请核验并制定重建计划。',ARTEMIS_CONFIRMED_HISTORY_CHANGED_REBUILD_REQUIRED:'最后确认消息内容改变，请核验目标历史并制定重建计划。',ARTEMIS_PROGRESS_INVALID:'Artemis 原生回执格式或队列绑定不符，请核验元数据。',ARTEMIS_QUEUE_CONFIGURATION_REQUIRES_PLAN:'队列持久化、非破坏、路由或保留设置不符，需要配置/重建计划。',ARTEMIS_SECURITY_EXCEPTION:'Artemis 认证或权限被拒绝，请检查目标账号及临时管理通道权限。',ARTEMIS_AUTOMATIC_RESOURCE_CHANGES_MUST_BE_DISABLED:'请关闭业务地址的自动创建/删除，使用专用前缀策略。'});
Object.assign(messages.en,{artemisQueuePrefix:'Retained queue prefix (generation suffix added)',artemisBrokerName:'Broker name (optional check)',artemisCopies:'Local synchronous storage copies',artemisHelp:'Initial Artemis profile: single Core endpoint, persistent non-destructive queue and synchronous commit. Consumer ACK retains history. Management permission and a temporary reply channel are required. Consumers must deduplicate and verify completion; cluster/TLS acceptance is pending.',ARTEMIS_CONFIRMED_HISTORY_MISSING_REBUILD_REQUIRED:'The last confirmed record is missing. Verify an older backup/target history and create a rebuild plan.',ARTEMIS_CONFIRMED_HISTORY_CHANGED_REBUILD_REQUIRED:'The last confirmed record changed. Verify target history before rebuilding.',ARTEMIS_PROGRESS_INVALID:'Artemis native receipt format or queue binding differs; verify metadata.',ARTEMIS_QUEUE_CONFIGURATION_REQUIRES_PLAN:'Queue durability, non-destructive mode, routing or retention differs; review a configuration/rebuild plan.',ARTEMIS_SECURITY_EXCEPTION:'Artemis rejected authentication or permissions; check credentials and temporary management-channel grants.',ARTEMIS_AUTOMATIC_RESOURCE_CHANGES_MUST_BE_DISABLED:'Disable business-address auto-creation/deletion using a dedicated prefix policy.'});

Object.assign(messages.zh,{
 clickHouseKeeperReplicas:'Keeper 数据副本数',clickHouseSingleServer:'单服务实例',
 CLICKHOUSE_REPLICATED_DATABASE_REQUIRED:'请先在 ClickHouse 部署 Replicated 元数据库和映射库，再检查连接。',
 CLICKHOUSE_KEEPER_TOPOLOGY_REQUIRES_PLAN:'ClickHouse 各映射库需要使用同一组数据副本，且位于同一个分片。',
 CLICKHOUSE_KEEPER_SETTINGS_REJECTED:'ClickHouse 入口未应用要求的多数派写入与顺序读取设置，请核对代理和账号约束。',
 CLICKHOUSE_KEEPER_REPLICA_UNAVAILABLE:'ClickHouse 数据副本或 Keeper 暂不可用。原回执保留，服务自动重试。'
});
Object.assign(messages.en,{
 clickHouseKeeperReplicas:'Keeper data replicas',clickHouseSingleServer:'Single server',
 CLICKHOUSE_REPLICATED_DATABASE_REQUIRED:'Create the Replicated metadata and mapped databases before checking the connection.',
 CLICKHOUSE_KEEPER_TOPOLOGY_REQUIRES_PLAN:'Use the same single shard and data replicas for all mapped ClickHouse databases.',
 CLICKHOUSE_KEEPER_SETTINGS_REJECTED:'The ClickHouse endpoint did not apply the required quorum and sequential-read settings. Verify the proxy and writer constraints.',
 CLICKHOUSE_KEEPER_REPLICA_UNAVAILABLE:'ClickHouse data replicas or Keeper are unavailable. The service keeps the previous receipt and retries.'
});
Object.assign(messages.zh,{VERSIONED_MATERIALIZATION:'版本化数据物化',UNCONFIRMED_IN_FLIGHT_MATERIALIZATION:'暂停不能撤回已进入目标的物化请求；业务接管前需要确认在途请求已结束。',operationDetails:'检查结果与操作详情',CLICKHOUSE_INDEX_CONVERSION_REQUIRES_PLAN:'源索引不能安全自动转换；请展开检查结果中的索引计划。可选择明确省略索引的 NONE 模式，新旧任务切换模式需要迁移计划。',CLICKHOUSE_FINAL_INDEX_SAFETY_UNSUPPORTED:'ClickHouse 缺少 FINAL 精确索引模式；请使用已验收版本或制定兼容计划。',CLICKHOUSE_DATA_DEFINITION_CHANGED:'ClickHouse 物理表或索引与预期布局不一致，已停止确认。',metadataSchema:'元数据 schema / database',clickHouseHelp:'ClickHouse 使用版本化物化和 FINAL 查询视图，事务内各行可能分批可见。JSON/日期时间保留为无损文本，业务 UNIQUE 不建约束；普通 BTREE/UNIQUE/GSI 转为非唯一跳数索引，检查结果列出差异。目标仅由同步服务写。恢复会核对原生回执，不能用空表替换旧断点。',CLICKHOUSE_CONFIRMED_HISTORY_MISSING_REBUILD_REQUIRED:'ClickHouse 已确认回执缺失，可能恢复了旧备份；请核验并制定重建计划。',CLICKHOUSE_RESOURCE_ID_CHANGED:'ClickHouse 对象身份改变，不能沿用原断点。',CLICKHOUSE_TABLE_DEFINITION_CHANGED:'ClickHouse 目标结构或查询视图改变，需要迁移/修复计划。',CLICKHOUSE_CONNECTION_RETRY:'ClickHouse 连接或响应中断，正在按持久断点重试。'});
Object.assign(messages.en,{VERSIONED_MATERIALIZATION:'Versioned materialization',UNCONFIRMED_IN_FLIGHT_MATERIALIZATION:'Pause cannot retract target requests already in flight; confirm quiescence before business takeover.',operationDetails:'Check results and operation details',CLICKHOUSE_INDEX_CONVERSION_REQUIRES_PLAN:'A source index needs an explicit conversion plan. Expand check results to review it. NONE explicitly omits indexes; switching an initialized task needs a migration plan.',CLICKHOUSE_FINAL_INDEX_SAFETY_UNSUPPORTED:'ClickHouse lacks FINAL exact index mode. Use an accepted version or create a compatibility plan.',CLICKHOUSE_DATA_DEFINITION_CHANGED:'ClickHouse physical table/indexes differ from the expected layout; confirmation stopped.',metadataSchema:'Metadata schema / database',clickHouseHelp:'ClickHouse uses versioned rows and FINAL query views. Rows within a transaction may become visible in separate batches. JSON/temporal values remain lossless text; business UNIQUE is not enforced. Plain BTREE/UNIQUE/GSI become non-unique skipping indexes; check results list differences. Only the sync service writes. Recovery verifies native receipts; empty replacement tables cannot reuse old checkpoints.',CLICKHOUSE_CONFIRMED_HISTORY_MISSING_REBUILD_REQUIRED:'A confirmed ClickHouse receipt is missing, possibly after an older backup. Verify history and create a rebuild plan.',CLICKHOUSE_RESOURCE_ID_CHANGED:'ClickHouse object identity changed; the old checkpoint cannot be reused.',CLICKHOUSE_TABLE_DEFINITION_CHANGED:'ClickHouse data or view definition changed; review a migration/repair plan.',CLICKHOUSE_CONNECTION_RETRY:'ClickHouse connection/response was interrupted; retrying from durable checkpoints.'});

Object.assign(messages.zh,{targetHelp:'选择目标产品并逐库显式映射，可添加多个目标实例。版本和验收范围见能力目录；高级连接设置可导入 YAML。',classicBroker:'Classic Broker 名称',classicAdmin:'Classic Jolokia 管理地址',classicHelp:"Classic 使用持久队列和独立保留回执。消费者必须使用选择器 rivomesh_record_type = 'EVENT'，按事件ID去重并按事务重组；禁止消费或清理 OWNER/回执。首次接入仅支持固定单Broker及KahaDB同步刷盘。",CLASSIC_CONSUMER_SELECTOR_REQUIRED:'消费者未使用规定的 EVENT 选择器，或正在消费回执队列；请修复后恢复此目标。',CLASSIC_CONFIRMED_HISTORY_MISSING_REBUILD_REQUIRED:'Classic 已确认回执缺失，可能回退了旧备份；需核验并制定重建计划。',CLASSIC_PUBLICATION_MANIFEST_MISSING_OR_CHANGED:'Classic 控制消息缺失或改变，不能沿旧断点创建空队列继续。'});
Object.assign(messages.en,{targetHelp:'Select products and explicitly map each database; add independent destinations. See the capability catalog for versions and acceptance scope. Import YAML for advanced connection settings.',classicBroker:'Classic broker name',classicAdmin:'Classic Jolokia URL',classicHelp:"Classic uses persistent event queues and separate retained receipts. Consumers must use selector rivomesh_record_type = 'EVENT', deduplicate event IDs and assemble transactions. Do not consume/clear OWNER or receipts. Initial profile: one fixed broker and synchronously flushed KahaDB.",CLASSIC_CONSUMER_SELECTOR_REQUIRED:'A consumer lacks the required EVENT selector or consumes receipts. Repair it before resuming this target.',CLASSIC_CONFIRMED_HISTORY_MISSING_REBUILD_REQUIRED:'A confirmed Classic receipt is missing, possibly after restoring an older backup. Verify history and create a rebuild plan.',CLASSIC_PUBLICATION_MANIFEST_MISSING_OR_CHANGED:'Classic ownership records are missing/changed. Empty queues cannot reuse old checkpoints.'});

window.RivomeshConfiguration={api,can,t,explain,notify,refresh,requestId,render,command,canRestoreArchivedTask:()=>!globalTasks(),renderMappingPreview,renderTaskPlan,layoutDialog,showManagedDialog,catalogObjectIcon,catalogObjectKind,openPage:view,openSqlWorkspace:()=>{if(can('ACCOUNT_ADMIN')&&session?.sqlWorkspaceAvailable)view('query-workspace');},session:()=>session,reviewEvidence:(task,id)=>openFailureEvidence(task,id),tasks:()=>latest.tasks.map(task=>task.id),credential:signIn,passwordCredential:signInPassword,register:(zh,en)=>{Object.assign(messages.zh,zh);Object.assign(messages.en,en);},task:id=>latest.tasks.find(task=>task.id===id)};

Object.assign(messages.zh,{taskScope:"限定任务数",TASK_NOT_FOUND:"任务不存在或当前账号无权访问。"});
Object.assign(messages.en,{taskScope:"Granted tasks",TASK_NOT_FOUND:"Task unavailable or not granted to this account."});

Object.assign(messages.zh,{noGrantedTasks:"暂无可见任务",noGrantedTasksHelp:"当前账号没有已加载的授权任务。管理员可配置任务授权并加载对应任务。"});
Object.assign(messages.en,{noGrantedTasks:"No granted pipelines",noGrantedTasksHelp:"This account has no loaded pipelines within its grants. An administrator can assign and load the required tasks."});

Object.assign(messages.zh,{dorisLoadUrl:"Doris BE 或 Stream Load 网关 HTTP 地址",dorisRedirectOrigins:"允许重定向的 HTTP 源地址（逗号分隔，可空）",dorisReplicas:"Doris 数据副本数",dorisBuckets:"每表分桶数",dorisIndexes:"次级索引策略",dorisHelp:"Doris 使用 Unique Key/MoW、源事件版本号及删除标记，事务可能分批可见。JSON/日期时间保留文本，二进制为base64；业务 UNIQUE/GSI 转为非唯一倒排索引，检查结果列出限制。仅同步服务写入；首批元数据身份校验需要 Doris ADMIN 权限。HTTP地址可直接使用BE，FE重定向需显式允许目标地址。默认3副本，单BE测试必须显式选择1。",DORIS_CONNECTION_RETRY:"Doris HTTP连接暂时中断，断点保留并自动重试。",DORIS_SQL_CONNECTION_RETRY:"Doris SQL入口暂不可用，正在重试。",DORIS_CONFIRMED_HISTORY_MISSING_REBUILD_REQUIRED:"Doris确认回执缺失，可能恢复了旧备份；需核验后制定重建计划。",DORIS_INDEX_CONVERSION_REQUIRES_PLAN:"Doris索引转换需要计划，请查看检查结果中的dorisIndexPlans。",DORIS_RESOURCE_ID_CHANGED:"Doris对象身份改变，不能复用原断点。",DORIS_REDIRECT_REJECTED:"Doris HTTP重定向目标未获允许，请核对同一集群的BE地址。"});
Object.assign(messages.en,{dorisLoadUrl:"Doris BE or Stream Load gateway HTTP origin",dorisRedirectOrigins:"Allowed redirect origins (comma-separated, optional)",dorisReplicas:"Doris data replicas",dorisBuckets:"Buckets per table",dorisIndexes:"Secondary index policy",dorisHelp:"Doris uses Unique Key/MoW, event versions and retained tombstones; transactions can appear in separate batches. JSON/temporal values remain text and binary is base64. Business UNIQUE/GSI become nonunique inverted indexes; check results list limits. Only the sync service writes. Initial identity verification requires Doris ADMIN. Use BE HTTP directly, or explicitly allow FE redirect origins. Default3 replicas; a one-BE test must select1.",DORIS_CONNECTION_RETRY:"Doris HTTP connection was interrupted; retrying with retained checkpoints.",DORIS_SQL_CONNECTION_RETRY:"Doris SQL entry point is temporarily unavailable; retrying.",DORIS_CONFIRMED_HISTORY_MISSING_REBUILD_REQUIRED:"A confirmed Doris receipt is missing, possibly after an older backup. Verify history and plan a rebuild.",DORIS_INDEX_CONVERSION_REQUIRES_PLAN:"A Doris index needs a conversion plan; review dorisIndexPlans in check results.",DORIS_RESOURCE_ID_CHANGED:"Doris object identity changed; the previous checkpoint cannot be reused.",DORIS_REDIRECT_REJECTED:"Doris redirected to an unapproved origin. Verify BE addresses in the same cluster."});
Object.assign(messages.zh,{
 dorisBaselineFile:'只读 Parquet 文件名',
 dorisBaselineBackend:'Doris BE 编号',
 dorisBaselineHelp:'将源表数据与 Doris 管理员准备的只读 Parquet 核对。核验后生成新查询视图，保留原表。',
 targetDorisBaselineHint:'在表级路由中仅选择一张有主键的表。使用单 BE，填入只读文件名和 BE 编号。最多核对 4,096 行。',
 dorisBaselineFileInvalid:'输入文件名，例如 retained.parquet。文件名只能包含字母、数字和下划线。',
 dorisBaselineBackendInvalid:'填入 Doris 管理员提供的 BE 编号。编号应为有效正整数。',
 DORIS_PARQUET_BASELINE_PROFILE_UNSUPPORTED:'在表级路由中勾选仅同步已列出的表，并配置一张源表。',
 DORIS_PARQUET_BASELINE_SERVER_PROFILE_UNSUPPORTED:'该基线需要通过验收的 Doris 4.1.3 单 FE、单 BE 构建。请检查目标版本与节点。',
 DORIS_PARQUET_BASELINE_BACKEND_CHANGED:'Parquet 实际读取节点与所填 BE 不一致。请核对只读挂载和 BE 编号。',
 DORIS_PARQUET_BASELINE_CONTENT_MISMATCH:'Parquet 里的数据与源端切点不一致。请核对切点并重新准备导出。',
 DORIS_PARQUET_BASELINE_OUTPUT_ALREADY_EXISTS:'目标名称已占用。请在表级路由中选择一个新的视图名称。'
});
Object.assign(messages.en,{
 dorisBaselineFile:'Read-only Parquet file name',
 dorisBaselineBackend:'Doris BE ID',
 dorisBaselineHelp:'RivoMesh compares the source table to the read-only Parquet prepared by your Doris administrator. A successful check publishes a new view and preserves the original table.',
 targetDorisBaselineHint:'Select one table with a primary key in Table routing. Use one backend and enter its ID and the read-only file name. The check covers up to 4,096 rows.',
 dorisBaselineFileInvalid:'Enter a file name such as retained.parquet. Use letters, digits and underscores in the name.',
 dorisBaselineBackendInvalid:'Enter the positive BE ID supplied by your Doris administrator.',
 DORIS_PARQUET_BASELINE_PROFILE_UNSUPPORTED:'Enable the explicit table list in Table routing and configure one source table.',
 DORIS_PARQUET_BASELINE_SERVER_PROFILE_UNSUPPORTED:'The baseline requires the verified single-FE, single-BE Doris 4.1.3 build. Check the destination version and nodes.',
 DORIS_PARQUET_BASELINE_BACKEND_CHANGED:'Doris read the Parquet from a different backend. Check the read-only mount and BE ID.',
 DORIS_PARQUET_BASELINE_CONTENT_MISMATCH:'The Parquet rows differ from the source checkpoint. Verify the checkpoint and prepare a new export.',
 DORIS_PARQUET_BASELINE_OUTPUT_ALREADY_EXISTS:'The destination name is occupied. Choose a new view name in Table routing.'
});
Object.assign(messages.zh,{
 gbase8aBaselineFile:'只读 PSV 导出文件名',
 gbase8aBaselineSha256:'导出文件 SHA-256',
 gbase8aBaselineHelp:'请由管理员把核对过的导出文件只读挂载到执行节点。核验后会生成新查询视图。',
 targetGbase8aBaselineHint:'仅选择一张未分片且有主键的源表。使用执行节点本机日志，最多核对 4,096 行。',
 gbase8aBaselineFileInvalid:'输入文件名，例如 retained.psv。文件名只能包含字母、数字和下划线。',
 gbase8aBaselineShaInvalid:'输入该 PSV 文件的 64 位十六进制 SHA-256 摘要。',
 gbase8aBaselineLocalJournal:'GBase 8a 的只读导出基线使用本地持久日志。请选择本地日志并关闭自动故障转移。',
 GBASE8A_SEALED_EXPORT_PROFILE_UNSUPPORTED:'在表级路由中勾选仅同步已列出的表，并配置一张未分片源表。',
 GBASE8A_SEALED_EXPORT_SEED_DIRECTORY_REQUIRED:'执行节点未配置只读种子目录。请让管理员挂载导出文件并设置种子目录环境变量。',
 GBASE8A_SEALED_EXPORT_FILE_CHANGED:'文件内容与已填写的 SHA-256 摘要不同。请核对原始导出文件。'
});
Object.assign(messages.en,{
 gbase8aBaselineFile:'Read-only PSV export file name',
 gbase8aBaselineSha256:'Export file SHA-256',
 gbase8aBaselineHelp:'Ask an administrator to mount the verified export read-only on the execution node. A successful check publishes a new view.',
 targetGbase8aBaselineHint:'Select one unsharded source table with a primary key. Use a local journal on the execution node. The check covers up to 4,096 rows.',
 gbase8aBaselineFileInvalid:'Enter a file name such as retained.psv. Use letters, digits and underscores in the name.',
 gbase8aBaselineShaInvalid:'Enter the 64-character hexadecimal SHA-256 digest of the PSV export.',
 gbase8aBaselineLocalJournal:'GBase 8a export baselines require a persistent local journal. Select the local journal and disable automatic failover.',
 GBASE8A_SEALED_EXPORT_PROFILE_UNSUPPORTED:'Enable the explicit table list in Table routing and configure one unsharded source table.',
 GBASE8A_SEALED_EXPORT_SEED_DIRECTORY_REQUIRED:'The execution node has no read-only seed directory. Ask an administrator to mount the export and configure its directory.',
 GBASE8A_SEALED_EXPORT_FILE_CHANGED:'The file contents differ from the entered SHA-256. Check the original export.'
});

Object.assign(messages.zh,{oceanBaseHelp:"OceanBase 首批支持 MySQL 兼容的业务租户，请使用 用户名@租户名。启动会核验产品、租户及强一致读取；自动创建映射数据库，不创建租户。业务 UNIQUE/GSI 可按策略转为普通索引，接管前需重建约束。Oracle 兼容模式尚未支持。",OCEANBASE_MYSQL_USER_TENANT_REQUIRED:"需要 OceanBase MySQL 兼容的业务租户，请核对目标地址、模式及用户名@租户名。"});
Object.assign(messages.en,{oceanBaseHelp:"The first OceanBase profile requires a MySQL-mode user tenant; use user@tenant. Startup verifies the vendor, tenant and strong reads. Mapped databases are created, tenants are not. Business UNIQUE/GSI can become ordinary indexes under the selected policy; restore constraints before takeover. Oracle mode is pending.",OCEANBASE_MYSQL_USER_TENANT_REQUIRED:"An OceanBase MySQL-mode user tenant is required. Check the endpoint, mode and user@tenant."});

Object.assign(messages.zh,{hiveAcknowledgement:"我已了解：Hive不创建普通BTREE/业务UNIQUE/GSI索引，接管业务前需单独评估",hiveTimeout:"Hive 单次操作超时（秒）",hiveHelp:"Hive 使用 ACID ORC 历史表和最新版本视图，跨表事务可能分批可见。38位以上小数、JSON、日期时间保留文本，二进制为base64。保留源行身份，但不创建业务索引或唯一约束。需要Hive事务管理器及持久仓库；首批支持直接二进制HiveServer2连接。服务端默认及所有读取会话必须关闭查询结果缓存（hive.query.results.cache.enabled=false），避免读取旧结果。此目标用于数仓，不自动当作OLTP接管库。",HIVE_INDEX_PLAN_REQUIRED:"请先确认Hive索引省略计划，业务索引不会自动创建。",HIVE_ACID_CONFIGURATION_REQUIRED:"Hive需要启用DbTxnManager和并发事务，请由数据库管理员配置后重试。",HIVE_CONNECTION_RETRY:"Hive连接暂时不可用，保留断点并重试。",HIVE_CONFIRMED_HISTORY_MISSING_REBUILD_REQUIRED:"Hive持久回执缺失，需核验仓库/元数据备份后制定重建计划。",HIVE_IDENTIFIER_PLAN_REQUIRED:"当前Hive目标名称需要转换计划，请使用兼容名称或先调整映射。"});
Object.assign(messages.en,{hiveAcknowledgement:"I understand: no ordinary BTREE/business UNIQUE/GSI indexes are created; application takeover needs separate assessment",hiveTimeout:"Hive operation timeout (seconds)",hiveHelp:"Hive uses ACID ORC history and latest-version views; cross-table transactions may appear in batches. Decimals wider than38 digits, JSON and temporal values remain text; binary is base64. Source row identity is retained, but business indexes/unique constraints are not created. Requires a transaction manager and durable warehouse. The first profile uses direct binary HiveServer2. Disable query-results cache on the server default and every reader (hive.query.results.cache.enabled=false) to avoid stale reads. This is a warehouse destination, not automatic OLTP takeover.",HIVE_INDEX_PLAN_REQUIRED:"Confirm the Hive index-omission plan first; business indexes are not automatically created.",HIVE_ACID_CONFIGURATION_REQUIRED:"Hive requires DbTxnManager and concurrency. Ask the database administrator to configure them before retrying.",HIVE_CONNECTION_RETRY:"Hive is temporarily unavailable; retaining progress and retrying.",HIVE_CONFIRMED_HISTORY_MISSING_REBUILD_REQUIRED:"A durable Hive receipt is missing. Verify warehouse/metastore backups and plan a rebuild.",HIVE_IDENTIFIER_PLAN_REQUIRED:"This Hive name needs a conversion plan. Use a compatible name or adjust its mapping first."});

Object.assign(messages.zh,{
 hiveBaselineDatabase:'导出表所在 Hive 数据库',
 hiveBaselineTable:'导出表名',
 hiveBaselineLocation:'HDFS 快照目录',
 hiveBaselineWebOrigin:'NameNode HTTPS 地址',
 hiveBaselineCertificate:'NameNode 证书 SHA-256',
 hiveBaselineReader:'HDFS 只读账号',
 hiveBaselineSnapshotId:'HDFS 快照 ID',
 hiveBaselineHelp:'请向 Hive 管理员获取只读快照的路径、原生 ID 和 NameNode 证书摘要。核对通过后，任务发布新查询视图。',
 targetHiveBaselineHint:'仅选一张有主键且未分片的 MySQL 表。继续使用执行节点的本地持久日志。',
 hiveBaselineDatabaseInvalid:'填入独立的 Hive 导出数据库，名称用字母、数字或下划线，不能用数字开头。',
 hiveBaselineTableInvalid:'填入 Hive 导出表名，使用字母、数字或下划线，不能用数字开头。',
 hiveBaselineLocationInvalid:'填入含端口和快照名的 HDFS 地址，例如 hdfs://namenode:8020/exports/.snapshot/savepoint/orders。',
 hiveBaselineWebOriginInvalid:'填入与 HDFS 地址使用同一主机的 HTTPS 地址和端口，例如 https://namenode:9871。',
 hiveBaselineCertificateInvalid:'填入 NameNode 证书的 64 位十六进制 SHA-256 摘要。',
 hiveBaselineReaderInvalid:'填入以字母开头的 HDFS 只读账号，最多 32 个字符。',
 hiveBaselineSnapshotIdInvalid:'填入 HDFS 返回的非负快照 ID。',
 hiveBaselineLocalJournal:'Hive 快照基线需要本地持久日志。请选择本地日志并关闭自动故障转移。',
 HIVE_HDFS_BASELINE_PROFILE_UNSUPPORTED:'在表级路由中勾选仅同步已列出的表，并配置一张未分片源表。',
 HIVE_HDFS_BASELINE_SNAPSHOT_AUTHORITY_CHANGED:'NameNode 的证书、实例标识或 RPC 地址与登记信息不符。请核对原 NameNode 和连接配置。',
 HIVE_HDFS_BASELINE_SNAPSHOT_ID_CHANGED:'快照的原生 ID 与登记信息不符。请恢复原快照后重试。',
 HIVE_HDFS_BASELINE_OPEN_FILE_CAPTURE_UNCONFIRMED:'请让 HDFS 管理员确认 NameNode 已开启快照捕获打开文件的选项。',
 HIVE_HDFS_BASELINE_SNAPSHOT_CATALOG_UNAVAILABLE:'暂时无法读取 NameNode 的 HTTPS 快照目录。请检查网络、证书和只读权限。',
 HIVE_HDFS_BASELINE_CONTENT_MISMATCH:'冻结导出数据与 MySQL 起点数据不一致。请核对原采集切点及该切点的导出。',
 HIVE_HDFS_BASELINE_RECEIPT_LOST:'Hive 基线回执缺失。请先核对 Hive 目录、仓库及任务日志的配对备份。'
});
Object.assign(messages.en,{
 hiveBaselineDatabase:'Hive database containing the export',
 hiveBaselineTable:'Export table',
 hiveBaselineLocation:'HDFS snapshot directory',
 hiveBaselineWebOrigin:'NameNode HTTPS address',
 hiveBaselineCertificate:'NameNode certificate SHA-256',
 hiveBaselineReader:'Read-only HDFS account',
 hiveBaselineSnapshotId:'HDFS snapshot ID',
 hiveBaselineHelp:'Ask your Hive administrator for the read-only snapshot path, native ID and NameNode certificate digest. Verification publishes a new view.',
 targetHiveBaselineHint:'Select one unsharded MySQL table with a primary key and use a local persistent journal on the execution node.',
 hiveBaselineDatabaseInvalid:'Enter the separate Hive database containing the export. Start with a letter or underscore and use letters, digits or underscores.',
 hiveBaselineTableInvalid:'Enter the Hive export table name. Start with a letter or underscore and use letters, digits or underscores.',
 hiveBaselineLocationInvalid:'Enter the HDFS address with the port and snapshot name, such as hdfs://namenode:8020/exports/.snapshot/savepoint/orders.',
 hiveBaselineWebOriginInvalid:'Enter the HTTPS address and port for the same host, such as https://namenode:9871.',
 hiveBaselineCertificateInvalid:'Enter the 64-character hexadecimal SHA-256 digest of the NameNode certificate.',
 hiveBaselineReaderInvalid:'Enter a read-only HDFS account starting with a letter and at most 32 characters long.',
 hiveBaselineSnapshotIdInvalid:'Enter the nonnegative snapshot ID returned by HDFS.',
 hiveBaselineLocalJournal:'Hive snapshot baselines require a persistent local journal. Select the local journal and disable automatic failover.',
 HIVE_HDFS_BASELINE_PROFILE_UNSUPPORTED:'Enable the explicit table list in Table routing and configure one unsharded source table.',
 HIVE_HDFS_BASELINE_SNAPSHOT_AUTHORITY_CHANGED:'The NameNode certificate, instance identity or RPC address differs. Check the original NameNode and connection settings.',
 HIVE_HDFS_BASELINE_SNAPSHOT_ID_CHANGED:'The native snapshot ID differs from the registered ID. Restore the original snapshot and retry.',
 HIVE_HDFS_BASELINE_OPEN_FILE_CAPTURE_UNCONFIRMED:'Ask the HDFS administrator to check that the NameNode captures open files in snapshots.',
 HIVE_HDFS_BASELINE_SNAPSHOT_CATALOG_UNAVAILABLE:'The NameNode HTTPS snapshot catalog is unavailable. Check the network, certificate and read permissions.',
 HIVE_HDFS_BASELINE_CONTENT_MISMATCH:'The frozen export differs from the MySQL starting data. Check the original capture position and the export for that position.',
 HIVE_HDFS_BASELINE_RECEIPT_LOST:'The Hive baseline receipt is missing. Check the paired Hive catalog, warehouse and journal backups.'
});

Object.assign(messages.zh,{HIVE_QUERY_CACHE_DISABLED_REQUIRED:"Hive查询结果缓存可能返回旧数据。请管理员将服务端默认和所有读取会话的 hive.query.results.cache.enabled 设为 false，再检查并恢复本目标；不要重置断点或据旧计数手工补数据。"});
Object.assign(messages.en,{HIVE_QUERY_CACHE_DISABLED_REQUIRED:"Hive query-results cache can return stale data. Ask the administrator to set hive.query.results.cache.enabled=false on the server default and every reader, then check and resume this destination. Do not reset checkpoints or add rows based on stale counts."});

Object.assign(messages.zh,{kingbaseHelp:'金仓当前为 PG 兼容模式实验适配。逐连接核验产品、database_mode、UTF8 和可写入口，保留空字符串并开启本地同步提交。其他兼容模式及 RAC/分布式场景需独立验收；业务 UNIQUE 可转普通索引，接管前恢复约束。',KINGBASE_PG_MODE_REQUIRED:'目标必须使用金仓 PG 兼容模式；其他模式需要单独的转换方案。',KINGBASE_PRODUCT_REQUIRED:'目标产品检查失败：请连接真实金仓数据库。',KINGBASE_UTF8_REQUIRED:'金仓目标数据库必须使用 UTF8 编码。',KINGBASE_WRITABLE_PRIMARY_REQUIRED:'金仓入口当前只读，等待可写主库恢复；不要修改同步断点。',KINGBASE_EMPTY_STRING_SEMANTICS_UNSUPPORTED:'目标把空字符串作为 NULL，需要兼容性处理，任务已暂停。'});
Object.assign(messages.en,{kingbaseHelp:'Experimental Kingbase PG-mode profile. Each connection checks product, database_mode, UTF8 and a writable endpoint, preserves empty strings and enables local synchronous commit. Other modes and RAC/distributed profiles need separate acceptance. Business UNIQUE may become ordinary indexes; restore constraints before takeover.',KINGBASE_PG_MODE_REQUIRED:'Kingbase PG mode is required; other modes need a separate conversion plan.',KINGBASE_PRODUCT_REQUIRED:'Product check failed: connect to a real Kingbase database.',KINGBASE_UTF8_REQUIRED:'The Kingbase destination requires UTF8 encoding.',KINGBASE_WRITABLE_PRIMARY_REQUIRED:'The Kingbase endpoint is read-only; waiting for a writable primary. Do not change checkpoints.',KINGBASE_EMPTY_STRING_SEMANTICS_UNSUPPORTED:'The destination treats empty strings as NULL; a compatibility plan is required.'});

Object.assign(messages.zh,{dmAcknowledgement:'我已了解：JSON保存为CLOB、超过38位小数保存为文本；接管前评估SQL类型语义',dmHelp:'达梦首批使用原生兼容模式0、UTF8、大小写敏感和BLANK_PAD_MODE=1，并要求提交等待日志刷盘。JSON和超38位小数按计划保留文本，不静默舍入；不自动修改实例参数。',DM_PRODUCT_REQUIRED:'目标必须为真实达梦数据库。',DM_NATIVE_MODE_REQUIRED:'达梦目标当前要求COMPATIBLE_MODE=0，其他模式需独立适配。',DM_UTF8_REQUIRED:'达梦目标要求UTF8编码（UNICODE_FLAG=1）。',DM_CASE_SENSITIVE_REQUIRED:'达梦目标要求大小写敏感，避免表名或行身份合并。',DM_BLANK_PAD_MODE_REQUIRED:'达梦目标要求BLANK_PAD_MODE=1；此初始化参数由DBA评估，服务不会修改。',DM_DURABLE_COMMIT_REQUIRED:'达梦COMMIT_WRITE必须为等待刷盘的WAIT模式，请DBA检查持久性配置。',DM_TEXT_CONVERSION_ACK_REQUIRED:'需要先确认JSON和超过38位小数的文本存储计划。',DM_LOB_INDEX_REQUIRES_PLAN:'达梦大字段不能直接沿用此索引，需要单独的类型/索引转换方案。'});
Object.assign(messages.en,{dmAcknowledgement:'I understand: JSON uses CLOB and decimals wider than38digits use text; review SQL semantics before takeover',dmHelp:'First DM profile: native mode0, UTF8, case-sensitive, BLANK_PAD_MODE=1 and commit WAIT for log flush. JSON/wide decimals retain planned text without silent rounding. Instance parameters are never changed automatically.',DM_PRODUCT_REQUIRED:'Connect to a real DM database.',DM_NATIVE_MODE_REQUIRED:'This DM profile requires COMPATIBLE_MODE=0; other modes need separate adaptation.',DM_UTF8_REQUIRED:'DM requires UTF8 (UNICODE_FLAG=1).',DM_CASE_SENSITIVE_REQUIRED:'DM requires case sensitivity to avoid merging identifiers or row identities.',DM_BLANK_PAD_MODE_REQUIRED:'DM requires BLANK_PAD_MODE=1. Have the DBA assess this initialization parameter; the service never changes it.',DM_DURABLE_COMMIT_REQUIRED:'DM COMMIT_WRITE must wait for log flush. Have the DBA check WAIT durability.',DM_TEXT_CONVERSION_ACK_REQUIRED:'Acknowledge the JSON/wide-decimal text storage plan first.',DM_LOB_INDEX_REQUIRES_PLAN:'This DM large-object index needs a separate type/index conversion plan.'});

Object.assign(messages.zh,{gbase8cHelp:'GBase 8c 当前为 PG/UTF8 实验适配。逐连接检查真实产品、兼容模式、可写入口和本地同步提交。8a、8s 是独立产品，不能使用本适配。分布式部署、其他模式和版本需单独验收；接管前恢复业务约束。',GBASE8C_PRODUCT_REQUIRED:'请连接真实 GBase 8c；8a、8s、PostgreSQL 和 openGauss 不能替代。',GBASE8C_PG_MODE_REQUIRED:'GBase 8c 当前适配要求 PG 兼容模式。',GBASE8C_UTF8_REQUIRED:'GBase 8c 目标数据库必须使用 UTF8 编码。',GBASE8C_WRITABLE_PRIMARY_REQUIRED:'GBase 8c 入口当前只读，等待可写主库恢复。',GBASE8C_EMPTY_STRING_SEMANTICS_UNSUPPORTED:'目标不能保留空字符串，需要兼容性处理。',GBASE8C_STRING_COMPARISON_REQUIRES_PLAN:'目标大小写或尾空格比较语义需要转换方案。'});
Object.assign(messages.en,{gbase8cHelp:'Experimental GBase 8c PG/UTF8 profile. Every connection verifies the actual product, compatibility mode, writable endpoint and local synchronous commit. 8a and 8s are separate products. Distributed deployments, other modes and versions require separate acceptance; restore business constraints before takeover.',GBASE8C_PRODUCT_REQUIRED:'Connect to actual GBase 8c; 8a/8s/PostgreSQL/openGauss are different products.',GBASE8C_PG_MODE_REQUIRED:'The current GBase 8c profile requires PG mode.',GBASE8C_UTF8_REQUIRED:'The GBase 8c database requires UTF8 encoding.',GBASE8C_WRITABLE_PRIMARY_REQUIRED:'The GBase 8c endpoint is read-only; waiting for a writable primary.',GBASE8C_EMPTY_STRING_SEMANTICS_UNSUPPORTED:'The destination cannot preserve empty strings; a compatibility plan is required.',GBASE8C_STRING_COMPARISON_REQUIRES_PLAN:'Destination case or trailing-space comparison semantics require a plan.'});

Object.assign(messages.zh,{loginHelp:'输入访问令牌以建立短期安全会话，刷新页面可继续使用。',SESSION_LOGOUT_FAILED:'服务器未确认退出。请重试退出，或关闭页面并联系管理员撤销会话。',CSRF_REJECTED:'页面安全凭证已失效，请刷新后重试。',ORIGIN_REJECTED:'站点地址与会话安全配置不符，请管理员检查 publicOrigin 和 HTTPS 设置。',AUTHENTICATION_CONFLICT:'浏览器会话与 API 令牌属于不同账号，请先退出当前会话。',SESSION_CAPACITY_REACHED:'当前登录会话已达上限，请稍后重试或联系管理员。',BROWSER_SESSIONS_DISABLED:'此部署关闭了浏览器会话，请管理员启用 sessions.enabled。'});
Object.assign(messages.en,{loginHelp:'Enter an access token to establish a short-lived session that survives page reload.',SESSION_LOGOUT_FAILED:'The server did not confirm sign-out. Retry, or close the page and ask an administrator to revoke the session.',CSRF_REJECTED:'The page security credential is stale. Reload and retry.',ORIGIN_REJECTED:'The site address does not match session security settings. Check publicOrigin and HTTPS.',AUTHENTICATION_CONFLICT:'The browser session and API token belong to different accounts. Sign out first.',SESSION_CAPACITY_REACHED:'The session limit has been reached. Retry later or contact an administrator.',BROWSER_SESSIONS_DISABLED:'Browser sessions are disabled. Ask an administrator to enable sessions.enabled.'});

Object.assign(messages.zh,{SHARED_ACCESS_POLICY_MISMATCH:'共享会话策略不一致，请核对所有节点的期限、容量、Cookie及审计保留设置。',ACCOUNT_DIRECTORY_CAPACITY:'共享账号目录已达容量上限，请减少授权列表或联系管理员评估容量。'});
Object.assign(messages.en,{SHARED_ACCESS_POLICY_MISMATCH:'Shared session policies differ. Align expiry,capacity,cookies and audit retention across nodes.',ACCOUNT_DIRECTORY_CAPACITY:'The shared account directory reached its size limit. Reduce grant lists or review capacity.'});

Object.assign(messages.zh,{WORKER_ENVIRONMENT_DENIED:'任务不能引用管理令牌或共享控制库凭据，请使用任务专用的环境变量。'});
Object.assign(messages.en,{WORKER_ENVIRONMENT_DENIED:'Tasks cannot reference management tokens or control-store credentials. Use task-specific environment variables.'});

Object.assign(messages.zh,{failurePhase:'故障阶段',failedSequence:'失败事务序号',failurePhase_UNKNOWN:'未知（缺少可信阶段记录）',failurePhase_TARGET_ACTIVATE:'目标连接或元数据激活',failurePhase_JOURNAL_READ:'读取持久日志',failurePhase_NORMALIZE:'规范化源事务',failurePhase_PROJECT:'目标映射与历史表结构',failurePhase_RECONCILE:'核对目标提交与日志确认',failurePhase_TARGET_APPLY:'应用目标事务',failurePhase_JOURNAL_ACK:'持久化日志确认',recoveryHint_TARGET_ACTIVATE:'检查目标连接、权限及元数据。修复后恢复会重试原事务。',recoveryHint_TARGET_APPLY:'核对约束、类型和目标数据。修复后恢复会重试完整原事务。',recoveryHint_RECONCILE:'需要核对目标提交凭据与日志确认。恢复会先核对，不要手工推进位点。',recoveryHint_PROJECT:'检查映射和历史表结构；修改配置前先查看预览。恢复仍重试原事务。',recoveryHint_UNKNOWN:'先检查诊断及日志。恢复仅重试原事务，不会跳过数据。',FAILURE_DIAGNOSTIC_UNAVAILABLE:'阶段记录无法验证；请检查日志存储，不能据此批准跳过或补偿。'});
Object.assign(messages.en,{failurePhase:'Failure phase',failedSequence:'Failed transaction sequence',failurePhase_UNKNOWN:'Unknown (no trusted phase record)',failurePhase_TARGET_ACTIVATE:'Destination connection or metadata activation',failurePhase_JOURNAL_READ:'Durable journal read',failurePhase_NORMALIZE:'Source transaction normalization',failurePhase_PROJECT:'Destination mapping and historical schema',failurePhase_RECONCILE:'Destination commit and journal ACK reconciliation',failurePhase_TARGET_APPLY:'Destination transaction apply',failurePhase_JOURNAL_ACK:'Durable journal acknowledgement',recoveryHint_TARGET_ACTIVATE:'Check destination connectivity,permissions and metadata. Resume retries the original transaction.',recoveryHint_TARGET_APPLY:'Check constraints,types and destination data. Resume retries the complete original transaction.',recoveryHint_RECONCILE:'Destination receipts and journal ACKs require reconciliation. Resume checks them first; do not advance positions manually.',recoveryHint_PROJECT:'Check mappings and historical schemas; preview configuration edits first. Resume still retries the original transaction.',recoveryHint_UNKNOWN:'Inspect diagnostics and logs first. Resume only retries the original transaction; it does not skip data.',FAILURE_DIAGNOSTIC_UNAVAILABLE:'The phase record could not be verified. Check journal storage; this cannot authorize skip or compensation.'});

Object.assign(messages.zh,{failurePhase_TARGET_PREPARE:'目标表结构准备',failurePhase_TARGET_SNAPSHOT:'目标全量快照投递',recoveryHint_TARGET_PREPARE:'检查目标建表权限、既有表结构和索引。修复后恢复会继续准备，不会跳过增量事务。',recoveryHint_TARGET_SNAPSHOT:'检查快照写入约束和目标状态。修复后恢复会核对快照分块断点，不会直接推进增量位点。'});
Object.assign(messages.en,{failurePhase_TARGET_PREPARE:'Destination schema preparation',failurePhase_TARGET_SNAPSHOT:'Destination snapshot delivery',recoveryHint_TARGET_PREPARE:'Check DDL permissions,existing schemas and indexes. Resume retries preparation; it does not skip incremental transactions.',recoveryHint_TARGET_SNAPSHOT:'Check snapshot write constraints and destination state. Resume reconciles snapshot part checkpoints; it does not advance incremental positions.'});

function closeFailureEvidence(){failureTicket++;if(failureDialog){const events=failureDialog.querySelector('.failure-event-list');if(events){events._failureEvents=null;events.replaceChildren();}failureDialog.close();failureDialog.replaceChildren();failureDialog.remove();failureDialog=null;}}
function failureLabel(tag,key){const element=text(tag,t(key));element.dataset.failureLabel=key;return element;}
function renderFailureActions(card,task,sub,pending){
 if(!can('TASK_CONFIG'))return;
 window.RivomeshRecovery?.renderSkipHint(card,task,sub);
 if(!session?.recoveryReview){card.append(text('p',t('failureReviewUnavailable'),'subtle'));return;}
 const review=text('button',t('createFailureEvidence'),'quiet');review.disabled=pending||['TARGET_PREPARE','TARGET_SNAPSHOT'].includes(sub.failurePhase);review.onclick=()=>command(task,'FAILURE_REVIEW',sub);card.append(review);
}
async function openFailureEvidence(task,id){
 closeFailureEvidence();const ticket=++failureTicket,dialog=document.createElement('dialog');failureDialog=dialog;dialog.className='failure-review-dialog';dialog.setAttribute('aria-label',t('viewFailureEvidence'));const heading=failureLabel('h2','viewFailureEvidence'),close=failureLabel('button','closeFailureEvidence'),content=text('div',t('loading'));close.onclick=closeFailureEvidence;dialog.addEventListener('cancel',event=>{event.preventDefault();closeFailureEvidence();});layoutDialog(dialog,heading,close,[content]);document.body.append(dialog);showManagedDialog(dialog);
 const current=()=>ticket===failureTicket&&dialog.isConnected;
 try{
  const base='/tasks/'+encodeURIComponent(task.id)+'/failure-evidence/'+encodeURIComponent(id),summary=await api(base);if(!current())return;
  if(summary.id!==id||!/^[0-9a-f]{64}$/.test(summary.hash||''))throw new Error(t('FAILURE_EVIDENCE_CONTENT_CHANGED'));
  content.replaceChildren(failureLabel('p','failureEvidenceReadOnly'),text('pre',JSON.stringify(summary,null,2)));renderFailureCheckpoint(content,task,id,summary.hash,summary);const controls=text('div','','detail-actions'),raw=failureLabel('button','rawFailureEvents'),normalized=failureLabel('button','normalizedFailureEvents'),previous=failureLabel('button','previousFailureEvents'),next=failureLabel('button','nextFailureEvents'),rows=text('div','','failure-event-list'),range=text('p','','subtle');controls.append(raw,normalized,previous,next);content.append(controls,range,rows);previous.disabled=true;next.disabled=true;normalized.disabled=summary.normalizedEvents==null;let view='RAW',from=0,nextFrom=null,history=[],pageGeneration=0;
  const page=async(selected,start,back=false)=>{
   const generation=++pageGeneration;raw.disabled=true;normalized.disabled=true;previous.disabled=true;next.disabled=true;rows.textContent=t('loading');
   try{const response=await api(base+'/events',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({view:selected,from:start,limit:20})});if(!current()||generation!==pageGeneration)return;if(response.id!==id||response.hash!==summary.hash)throw new Error(t('FAILURE_EVIDENCE_CONTENT_CHANGED'));
    if(selected!==view){history=[];}else if(back){history.pop();}else if(start!==from){history.push(from);}view=selected;from=start;nextFrom=Number.isSafeInteger(response.next)&&response.next>from?response.next:null;renderFailureEvents(rows,response.events||[]);range.textContent=((response.events||[]).length?from+1:0)+' / '+Number(response.total||0);
   }catch(error){if(current()&&generation===pageGeneration)rows.textContent=error.message;}
   finally{if(current()&&generation===pageGeneration){raw.disabled=false;normalized.disabled=summary.normalizedEvents==null;previous.disabled=!history.length;next.disabled=nextFrom==null;}}
  };
  raw.onclick=()=>{history=[];from=0;page('RAW',0);};normalized.onclick=()=>{history=[];from=0;page('NORMALIZED',0);};previous.onclick=()=>{if(history.length)page(view,history[history.length-1],true);};next.onclick=()=>{if(nextFrom!=null)page(view,nextFrom);};
 }catch(error){if(current())content.textContent=error.message;}
}
Object.assign(messages.zh,{createFailureEvidence:'保存事务审阅证据',viewFailureEvidence:'查看事务证据',closeFailureEvidence:'关闭审阅',rawFailureEvents:'显示原始事件',normalizedFailureEvents:'显示规范化事件',previousFailureEvents:'上一页事件',nextFailureEvents:'下一页事件',failureEvidenceReadOnly:'这是已保存的历史观察。查看事件不会跳过、补偿或恢复任务，也不能据此判断目标是否已提交。',failureReviewUnavailable:'此部署尚未启用事务审阅，请联系管理员。',failure_review:'事务审阅',FAILURE_EVIDENCE_READY:'事务证据已保存，可以打开审阅。',FAILURE_REVIEW_DISABLED:'此集群尚未启用事务审阅。',FAILURE_REVIEW_REQUIRES_PAUSED:'请先定位已暂停的目标及其错误版本。',FAILURE_REVIEW_REQUIRES_INCREMENTAL_FAILURE:'结构准备或全量快照失败不能作为增量事务审阅。',FAILURE_TRANSACTION_UNAVAILABLE:'目前没有可审阅的完整增量事务。',FAILURE_EVIDENCE_CONTENT_CHANGED:'证据内容无法验证，请检查原执行节点的证据目录。',FAILURE_EVIDENCE_CAPACITY:'证据目录已满，旧证据已保留。请管理员检查容量。',FAILURE_EVIDENCE_EVENT_TOO_LARGE:'单个事件超过本页读取限额，未返回截断镜像。',FAILURE_EVIDENCE_NOT_NORMALIZED:'此事务尚无已保存的规范化内容。'});
Object.assign(messages.en,{createFailureEvidence:'Retain transaction evidence',viewFailureEvidence:'Review transaction evidence',closeFailureEvidence:'Close review',rawFailureEvents:'Show raw events',normalizedFailureEvents:'Show normalized events',previousFailureEvents:'Previous events',nextFailureEvents:'Next events',failureEvidenceReadOnly:'This is a retained historical observation. Reading events does not skip,compensate or resume and cannot establish destination commit status.',failureReviewUnavailable:'Transaction review is not enabled for this deployment. Contact an administrator.',failure_review:'Transaction review',FAILURE_EVIDENCE_READY:'Transaction evidence is retained and ready to review.',FAILURE_REVIEW_DISABLED:'Transaction review is not enabled for this cluster.',FAILURE_REVIEW_REQUIRES_PAUSED:'Select a paused destination and its error generation.',FAILURE_REVIEW_REQUIRES_INCREMENTAL_FAILURE:'Preparation or snapshot faults cannot be reviewed as incremental transactions.',FAILURE_TRANSACTION_UNAVAILABLE:'No complete incremental transaction is currently available for review.',FAILURE_EVIDENCE_CONTENT_CHANGED:'Evidence verification failed. Check the original execution node evidence directory.',FAILURE_EVIDENCE_CAPACITY:'Evidence storage is full. Existing records were preserved;ask an administrator to review capacity.',FAILURE_EVIDENCE_EVENT_TOO_LARGE:'One event exceeds the page budget. No truncated image was returned.',FAILURE_EVIDENCE_NOT_NORMALIZED:'This transaction has no retained normalized content.'});

function renderFailureCheckpoint(root,task,id,hash,summary){
 const operation=(task.operations||[]).find(op=>op.failureEvidenceId===id&&op.status==='SUCCEEDED'),result=operation?.result,observation=result?.checkpointObservation,section=text('section','','failure-checkpoint');section.append(failureLabel('h3','failureCheckpointTitle'),failureLabel('p','failureCheckpointHistorical'));
 if(observation){
  if(observation.evidenceId!==id||observation.evidenceHash!==hash||!['CHECKPOINT_NOT_ADVANCED','COMMITTED_UNACKNOWLEDGED'].includes(observation.verdict)){section.append(failureLabel('p','FAILURE_EVIDENCE_CONTENT_CHANGED'));}
  else{section.append(failureLabel('p','checkpoint_'+observation.verdict),text('pre',JSON.stringify(observation,null,2)));if(observation.targetFenceRequired)section.append(failureLabel('p','failureCheckpointNeedsFence'));renderCommitConfirmation(section,task,observation);window.RivomeshRecovery?.renderSkipApproval(section,task,id,hash,summary,observation,closeFailureEvidence);window.RivomeshRecovery?.renderCompensationPreview(section,task,id,hash,summary,observation,closeFailureEvidence);window.RivomeshRecovery?.renderCorrection(section,task,id,hash,summary,observation,closeFailureEvidence);}
 }else{
  section.append(failureLabel('p','failureCheckpointUnavailable'));
  if(result?.checkpointProblem)section.append(text('code',String(result.checkpointProblem)));
  window.RivomeshRecovery?.renderSkipApproval(section,task,id,hash,summary,undefined,closeFailureEvidence);
 }
 root.append(section);
}
Object.assign(messages.zh,{failureCheckpointTitle:'目标断点核对',failureCheckpointHistorical:'以下为保存事务证据时的观察，不代表当前状态，也不是跳过或补偿授权。重新保存事务证据可重新核对。',checkpoint_CHECKPOINT_NOT_ADVANCED:'目标原生断点未前进。此结果不能证明业务数据不存在。',checkpoint_COMMITTED_UNACKNOWLEDGED:'目标已提交该事务，日志尚未确认。应先恢复确认，不能当作未应用事务跳过或再次补偿。',failureCheckpointNeedsFence:'目标 epoch 落后，后续写操作前必须先完成围栏。',failureCheckpointUnavailable:'本次没有可用的断点核对结果。目标可能不支持核对、日志已经变化，或执行节点版本较旧。'});
Object.assign(messages.en,{failureCheckpointTitle:'Destination checkpoint comparison',failureCheckpointHistorical:'This observation was made while retaining evidence. It is not current status or skip/compensation approval. Retain new evidence to compare again.',checkpoint_CHECKPOINT_NOT_ADVANCED:'The native destination checkpoint has not advanced. This does not prove business data is absent.',checkpoint_COMMITTED_UNACKNOWLEDGED:'The destination committed this transaction but the journal has not acknowledged it. Reconcile acknowledgment before any skip or compensation.',failureCheckpointNeedsFence:'The destination epoch lags. Fence it before a later mutation.',failureCheckpointUnavailable:'No checkpoint comparison is available. The target may be unsupported, the journal may have changed, or the execution member may use an older version.'});

function renderCommitConfirmation(root,task,observation){
 if(!session?.recoveryCommit||!can('TASK_CONFIG')||observation.verdict!=='COMMITTED_UNACKNOWLEDGED')return;
 const sub=task.status?.subscriptions?.find(item=>item.id===observation.subscriptionId);
 if(task.desired!=='PAUSED'||task.status?.run_state!=='PAUSED'||task.status?.epoch!==observation.journalEpoch||sub?.state!=='PAUSED'||sub?.errorGeneration!==observation.errorGeneration||sub?.acknowledged!==observation.acknowledged||observation.targetFenceRequired){root.append(failureLabel('p','failureCommitPauseFirst'));return;}
 const reason=document.createElement('textarea');reason.maxLength=1000;reason.rows=3;reason.setAttribute('aria-label',t('failureCommitReason'));const label=text('label');label.append(failureLabel('span','failureCommitReason'),reason);const approval=document.createElement('input');approval.type='checkbox';const acknowledgment=text('label');acknowledgment.append(approval,failureLabel('span','failureCommitApproval'));const button=failureLabel('button','confirmCommittedTransaction');button.disabled=true;const update=()=>button.disabled=!approval.checked||reason.value.trim().length<8;reason.oninput=update;approval.onchange=update;
 button.onclick=async()=>{if(button.disabled)return;button.disabled=true;try{await api('/tasks/'+encodeURIComponent(task.id)+'/actions',{method:'POST',headers:{'Content-Type':'application/json','X-Request-ID':requestId()},body:JSON.stringify({action:'CONFIRM_COMMIT',expectedRevision:task.revision,errorCount:observation.errorGeneration,subscriptionId:observation.subscriptionId,commit:{evidenceId:observation.evidenceId,evidenceHash:observation.evidenceHash,reason:reason.value}})});closeFailureEvidence();notify(t('accepted'));await refresh();}catch(error){notify(error.message);update();}};
 root.append(failureLabel('p','failureCommitLeavesPaused'),label,acknowledgment,button);
}
Object.assign(messages.zh,{failureCommitPauseFirst:'请先暂停整个任务、确认目标围栏，并重新保存事务证据。当前观察或暂停状态不满足确认条件。',failureCommitReason:'确认原因（至少8个字符）',failureCommitApproval:'我已核对事务和目标提交结果，确认仅恢复这一事务的日志确认。',confirmCommittedTransaction:'确认已提交事务',failureCommitLeavesPaused:'此操作只确认已提交事务的日志 ACK，保持任务和目标暂停。不会重写业务行，也不会跳过未提交事务。',confirm_commit:'确认已提交事务',FAILURE_ACK_CONFIRMED:'已恢复该事务的日志确认；任务和目标保持暂停。',FAILURE_ACK_DISABLED:'集群尚未启用人工提交确认。',FAILURE_ACK_REQUIRES_PIPELINE_PAUSED:'请先暂停整个任务并保存新证据。',FAILURE_ACK_TARGET_FENCE_REQUIRED:'请重试暂停流程以确认目标围栏，再保存新证据。',FAILURE_ACK_COMMIT_NOT_PROVEN:'目标提交内容无法证明与证据一致，已拒绝推进 ACK。'});
Object.assign(messages.en,{failureCommitPauseFirst:'Pause the whole task,confirm destination fencing,and retain fresh evidence. The current observation or pause state cannot authorize confirmation.',failureCommitReason:'Confirmation reason (at least 8 characters)',failureCommitApproval:'I reviewed the transaction and destination commit,and confirm restoring only this transaction acknowledgment.',confirmCommittedTransaction:'Confirm committed transaction',failureCommitLeavesPaused:'Only restore journal ACK for this proven commit. Keep the task and destination paused;do not rewrite rows or skip an uncommitted transaction.',confirm_commit:'Confirm committed transaction',FAILURE_ACK_CONFIRMED:'Journal acknowledgment restored;task and destination remain paused.',FAILURE_ACK_DISABLED:'Manual commit confirmation is not enabled for this cluster.',FAILURE_ACK_REQUIRES_PIPELINE_PAUSED:'Pause the whole task and retain fresh evidence first.',FAILURE_ACK_TARGET_FENCE_REQUIRED:'Retry pause to confirm destination fencing,then retain fresh evidence.',FAILURE_ACK_COMMIT_NOT_PROVEN:'The destination commit does not match the evidence. ACK was not advanced.'});

function renderFailureEvents(root,events){
 root._failureEvents=events;root.replaceChildren();if(!events.length){root.append(text('p',t('noFailureEvents'),'subtle'));return;}
 const cell=(image,index)=>image==null?t('imageNotApplicable'):!image[index]?.present?t('imageNotProvided'):image[index].value===null?'SQL NULL':String(image[index].value);
 for(const item of events){const event=item.event||{},article=text('article'),heading=text('h3',String(Number(item.ordinal||0)+1)+' · '+(item.table||event.tableId||'')+' · '+t('failureOperation_'+event.operation));article.append(heading,text('p',String(event.eventId||''),'subtle'));
  if(Array.isArray(item.columns)&&item.columns.length){const table=text('table'),header=text('tr');for(const key of ['failureColumn','failureType','failureBefore','failureAfter'])header.append(text('th',t(key)));table.append(header);item.columns.forEach((column,index)=>{const row=text('tr');row.append(text('td',column.name+(column.generationKind?' · '+column.generationKind:'')),text('td',column.sourceType||column.type+(column.type==='DECIMAL'&&column.precision?'('+column.precision+','+column.scale+')':'')),text('td',cell(event.before,index)),text('td',cell(event.after,index)));table.append(row);});article.append(table);}
  const detail=text('details');detail.append(text('summary',t('failureRawDetails')),text('pre',JSON.stringify(item,null,2)));article.append(detail);root.append(article);
 }
}
Object.assign(messages.zh,{failureColumn:'源列',failureType:'类型',failureBefore:'前镜像',failureAfter:'后镜像',imageNotApplicable:'不适用',imageNotProvided:'未提供',noFailureEvents:'本页没有事件',failureRawDetails:'原始事件详情',failureOperation_INSERT:'插入',failureOperation_UPDATE:'更新',failureOperation_DELETE:'删除',failureOperation_SNAPSHOT:'全量行',failureOperation_DDL:'结构事件',failureOperation_BARRIER:'屏障'});
Object.assign(messages.en,{failureColumn:'Source column',failureType:'Type',failureBefore:'Before image',failureAfter:'After image',imageNotApplicable:'Not applicable',imageNotProvided:'Not provided',noFailureEvents:'No events on this page',failureRawDetails:'Raw event details',failureOperation_INSERT:'Insert',failureOperation_UPDATE:'Update',failureOperation_DELETE:'Delete',failureOperation_SNAPSHOT:'Snapshot row',failureOperation_DDL:'Schema event',failureOperation_BARRIER:'Barrier'});

Object.assign(messages.zh,{safeCoveredSequence:'安全覆盖序号（含显式跳过）',contiguousAppliedSequence:'连续已应用序号（遇跳过停止）',contiguousDeliveredSequence:'连续未跳过投递序号',firstSkippedSequence:'首次显式跳过序号',progress_KEY_VALUE_COMMITTED:'Redis 键值已提交',progress_DOCUMENT_COMMITTED:'MongoDB 文档已提交',progress_SQL_COMMITTED:'SQL目标已提交；共同点核验不会改写原事务为已应用。',progress_BROKER_ACCEPTED:'Broker已确认接收，不代表下游消费者已完成处理。',progress_MATERIALIZER_ACKNOWLEDGED:'物化协议已确认，不代表所有副本已对外可见。'});
Object.assign(messages.en,{safeCoveredSequence:'Safe coverage (includes explicit skips)',contiguousAppliedSequence:'Contiguous applied sequence (stops before a skip)',contiguousDeliveredSequence:'Contiguous delivery without skips',firstSkippedSequence:'First explicitly skipped sequence',progress_KEY_VALUE_COMMITTED:'Redis keys committed',progress_DOCUMENT_COMMITTED:'MongoDB documents committed',progress_SQL_COMMITTED:'SQL destination committed;common-cut verification does not relabel the original transaction as applied.',progress_BROKER_ACCEPTED:'Broker acknowledged receipt,not downstream consumer completion.',progress_MATERIALIZER_ACKNOWLEDGED:'Materialization protocol acknowledged,not proof of visibility on every replica.'});

Object.assign(messages.zh,{
 gbase8sHelp:'GBase 8s V8.8 SQLI 首批档案。将一个 MySQL 库映射到已创建的 UTF-8 日志数据库。业务表和回执在该库，使用外置 GBase 8s JDBC。',
 GBASE8S_ONE_LOGGED_DATABASE_REQUIRED:'请选择一个 MySQL 源库，并填写一个已启用事务日志的 GBase 8s 数据库。',
 GBASE8S_CONNECTED_DATABASE_MISMATCH:'JDBC 连接中的数据库名必须与目标映射一致。',
 GBASE8S_UNBUFFERED_NON_ANSI_LOG_REQUIRED:'目标库需预建为非 ANSI 模式并使用非缓冲事务日志。',
 GBASE8S_TEXT_IDENTITY_REQUIRES_PLAN:'GBase 8s 首批档案需要数值身份键。',
 GBASE8S_EMPTY_STRING_REQUIRES_PLAN:'GBase 8s 无法按本档案保留空字符串，请审阅源数据和目标映射。'
});
Object.assign(messages.en,{
 gbase8sHelp:'Initial SQLI profile for GBase 8s V8.8. Map one MySQL database to a provisioned UTF-8 logged database. Data and receipts share that database and use an external GBase 8s JDBC driver.',
 GBASE8S_ONE_LOGGED_DATABASE_REQUIRED:'Choose one MySQL source database and one logged GBase 8s destination database.',
 GBASE8S_CONNECTED_DATABASE_MISMATCH:'The JDBC database must match the configured destination mapping.',
 GBASE8S_UNBUFFERED_NON_ANSI_LOG_REQUIRED:'Provision a non-ANSI database with unbuffered transaction logging.',
 GBASE8S_TEXT_IDENTITY_REQUIRES_PLAN:'The initial GBase 8s profile requires numeric identity columns.',
 GBASE8S_EMPTY_STRING_REQUIRES_PLAN:'Review the source data and mapping. This GBase 8s profile cannot preserve empty strings.'
});

Object.assign(messages.zh, {
 "gaussLsnGuideTitle": "LSN 槽核对 SQL",
 "gaussLsnGuideHelp": "用任务源端账号在选中的数据库运行此只读查询。空闲 LSN 槽的 confirmed_csn 为 0 或空，起点填 confirmed_flush。",
 "gaussLsnPositionHelp": "填写专用 LSN 槽的 confirmed_flush，格式如 0/16B6E40。",
 "gaussLsnSlotVerified": "已读取当前槽的确认 LSN {lsn}。",
 "gaussSlotNotFound": "当前数据库的可见槽目录未找到这个名称。请核对槽名、数据库和 mppdb_decoding 插件。",
 "gaussSlotPartialInventory": "目录仅展示部分槽。请运行核对 SQL 确认所需的专用槽。",
 "gaussProbeAuth": "源端账号登录被拒绝。请在「连接」核对源端凭据后重新探测。",
 "gaussProbeNetwork": "执行节点无法连接源库。请检查地址、端口和网络。",
 "gaussProbeRevision": "连接已更新。请重新选择最新的连接修订后探测。",
 "gaussProbeRole": "此连接未配置源端用途。请启用源端并保存凭据。",
 "GAUSSDB_SLOT_PROBE_CN_SETTINGS_UNAVAILABLE": "无法读取 CN 的 GTM 和逻辑解码设置。请让 DBA 核对当前连接及参数可读性。",
 "GAUSSDB_REPLICATION_ATTRIBUTE_MISSING": "源端账号缺少 REPLICATION 属性或等效权限。槽目录读取、建槽和日志采集需分别核对。",
 "GAUSSDB_SLOT_PROBE_PROFILE_UNSUPPORTED": "当前实例或拓扑没有可用的增量槽探测档案。请核对连接的节点和内核版本。",
 "GAUSSDB_SLOT_PROBE_PRIMARY_REQUIRED": "当前连接未确认是可写主库。请切换到主库或可写 CN。",
 "GAUSSDB_SLOT_PROBE_UTF8_REQUIRED": "当前增量档案支持 UTF8。分布式还支持按 UTF8 校验的 SQL_ASCII。",
 "gaussSqlAsciiInfo": "SQL_ASCII 库的源端文本按 UTF8 校验。",
 "GAUSSDB_CDC_CLIENT_UTF8_REQUIRED": "SQL_ASCII 源需要 UTF8 客户端编码。请检查连接中的 characterEncoding 设置。",
 "GAUSSDB_CDC_SOURCE_TEXT_NOT_UTF8": "源端文本包含无法按 UTF8 解码的字节。请保留复制槽和持久断点，核对源数据编码。",
 "GAUSSDB_SLOT_PROBE_CENTRALIZED_B_REQUIRED": "集中式增量档案要求 B 兼容模式。请核对当前数据库的兼容模式。",
 "GAUSSDB_SLOT_PROBE_COMPATIBILITY_UNSUPPORTED": "当前数据库的兼容模式超出分布式增量档案支持范围。",
 "GAUSSDB_SLOT_PROBE_KERNEL_UNSUPPORTED": "当前内核版本超出已适配的增量档案范围。请在「检查源端条件」核对版本。",
 "GAUSSDB_SLOT_PROBE_LOGICAL_WAL_REQUIRED": "当前 wal_level 未设为 logical。请让 DBA 检查逻辑解码配置。",
 "GAUSSDB_SLOT_PROBE_FOUND_CSN": "目录中找到 CSN 槽。当前接入需要空闲 LSN 槽，请让 DBA 准备专用槽并核对 confirmed_flush。",
 "GAUSSDB_SLOT_PROBE_FOUND_LSN": "目录中找到 LSN 槽。CN 集群增量需要空闲 CSN 槽，请让 DBA 核对建槽时的输出顺序 1。",
 "GAUSSDB_SLOT_PROBE_ACTIVE": "所需类型的槽正在被会话使用。请核对槽的归属，使用此任务专用的空闲槽。",
 "GAUSSDB_SLOT_PROBE_POSITION_UNAVAILABLE": "槽的确认位点或 WAL 保留起点缺失。请让 DBA 核对槽是否已就绪。",
 "GAUSSDB_SLOT_PROBE_CSN_MISMATCH": "探测到的 CSN 不一致。请逐一核对 CN 和各主 DN 的同名槽，确认起点后再继续。",
 "GAUSSDB_SLOT_PROBE_CATALOG_DENIED": "源端账号无权读取逻辑复制槽目录。请用同一账号运行核对 SQL，交由 DBA 检查授权。",
 "GAUSSDB_SLOT_PROBE_CATALOG_UNSUPPORTED": "当前内核的槽目录函数或返回字段与向导探测要求不兼容。请核对内核版本与档案。",
 "GAUSSDB_SLOT_PROBE_DN_UNSUPPORTED": "当前 CN 拒绝了跨 DN 查询方式。请 DBA 核对 EXECUTE DIRECT 支持情况和限制。",
 "GAUSSDB_SLOT_PROBE_DN_UNAVAILABLE": "从 CN 读取主 DN 槽位时失败。请运行向导 SQL 核对各主 DN 是否可达及槽位是否可读。",
 "GAUSSDB_SLOT_PROBE_TIMEOUT": "槽位探测超时。请检查执行节点到源库的可达性，再点「重新探测」。"
});
Object.assign(messages.zh,{
 gaussScopeDatabase:'整个数据库',gaussScopeSchemas:'所选 Schema',gaussDedicatedSlot:'确认此复制槽仅供本任务使用',
 gaussPickConnection:'选择源连接后自动识别拓扑及可用同步模式。',gaussDetecting:'正在检查 GaussDB 源端…',
 gaussProbeAgain:'重新探测',gaussProbeFailed:'无法识别源端拓扑。请检查源端条件并重新探测。',gaussModeUnavailable:'当前源连接不支持所选同步模式。',
 gaussDetectedCentralized:'已识别集中式 GaussDB。',gaussDetectedStandalone:'已识别单机版 GaussDB，可运行仅全量。',
 gaussDetectedCoordinator:'已识别分布式协调节点（CN）。集群增量使用 CSN 流（实验）。',
 gaussReplicationPort:'CN 复制端口（可选）',gaussReplicationPortDefault:'默认 SQL 端口 + 1',gaussStartCsn:'初始 CSN（十进制）',
 gaussFieldHowTo:'如何获取{field}',
 gaussFieldSlotQuery:'查询已有槽（只读）',
 gaussFieldSlotCreate:'创建专用复制槽',
 gaussFieldCheckLsn:'核对新槽并获取起点 LSN（只读）',
 gaussFieldCheckCsn:'核对各主 DN 的槽并获取初始 CSN（只读）',
 gaussSlotProvision:'自动创建并填充',
 gaussSlotManual:'查看手动建槽 SQL',
 gaussSlotProvisionHelp:'当前没有已核对的空闲槽。可使用此源账号创建任务专用槽。',
 gaussSlotProvisionBusy:'正在创建并核对复制槽 {slot}…',
 gaussSlotProvisionError:'自动创建或核对复制槽 {slot} 失败。',
 gaussSlotProvisionReady:'已创建并核对专用槽 {slot}，已填入起点。',
 gaussSlotProvisionWait:'请等待复制槽创建和核对完成。',
 GAUSSDB_SLOT_CREATE_PERMISSION_DENIED:'当前源账号没有建槽权限。请让有 SYSADMIN、REPLICATION 或继承 gs_role_replication 权限的账号执行下方建槽 SQL。',
 GAUSSDB_SLOT_CREATE_SOURCE_CHANGED:'数据库或拓扑与探测结果不一致。请选择连接实际指向的源库后重新探测。',
 GAUSSDB_SLOT_CREATE_BUSY:'同一源库正在准备复制槽。稍后再次核对同一个槽名。',
 GAUSSDB_SLOT_CREATE_INVENTORY_INCOMPLETE:'当前探测未覆盖全部槽名。请使用只读 SQL 核对候选槽。',
 GAUSSDB_SLOT_CREATE_CANDIDATE_AVAILABLE:'重新检查时发现已有空闲候选槽，请确认其用途后选择。',
 GAUSSDB_SLOT_CREATE_PARTIAL:'该槽已出现在部分主 DN。请 DBA 核对同名槽及归属后再处理。',
 GAUSSDB_SLOT_CREATE_UNCONFIRMED:'数据库尚未确认结果。先运行下方核对 SQL；重试会检查同一个槽名。',
 GAUSSDB_SLOT_CREATE_CAPACITY:'实例的复制槽或连接已达到上限。请核对现有槽及 max_replication_slots。',
 GAUSSDB_SLOT_CREATE_UNSUPPORTED:'源端未提供此建槽接口。请核对内核版本和采集模式。',
 gaussFieldCreateLsnSlot:'请用有复制权限的账号在当前源数据库的可写主节点执行。将 {slot} 换成本任务的专用槽名，保留输出顺序 0。建槽后重新探测，起点填该槽的 confirmed_flush。',
 gaussFieldCreateCnSlot:'请用有复制权限的账号在当前源数据库的 CN 上执行。将 {slot} 换成本任务的专用槽名，保留输出顺序 1。建槽后重新探测，初始 CSN 使用各主 DN 核对一致的 confirmed_csn。',
 gaussFieldCnSlot:'用任务的源端账号连接同一 CN 和数据库，查询并填写专用槽的 slot_name，再核对各主 DN。',
 gaussFieldLsnSlot:'用任务的源端账号连接所选数据库，填写空闲 LSN 槽的 slot_name。槽需要专用于此任务，active 为 false，confirmed_csn 为 0 或空。',
 gaussFieldCsn:'CN 上的 confirmed_csn 可以是 NULL。请在同一 CN 和数据库运行下方查询，核对各主 DN。只有每个主 DN 都返回空闲的同名槽、有效的 restart_lsn、且 confirmed_csn 为相同的非零十进制数时，向导才会自动填写该值。',
 gaussFieldLsnMissing:'confirmed_flush 或 restart_lsn 为 NULL 时，向导会留空。请 DBA 在所连接的源库主节点准备 output_order = 0 的专用 mppdb_decoding 槽，再重新探测。起点使用 confirmed_flush。',
 gaussCnGuideTitle:'CN 增量配置与核对 SQL',
 gaussCnGuideConnection:'用任务的源端账号在 DBeaver 或 gsql 连接同一个 CN 和源数据库，逐条执行只读查询。',
 gaussCnGuideDn:'核对各主 DN 的查询权限',gaussCnGuideDnHelp:'保留外层 EXECUTE DIRECT。正常时每个主 DN 返回一个节点名。',
 gaussCnGuidePermission:'如果返回权限不足，请把报错和以下参数值交给 DBA 核对。REPLICATION 和 EXECUTE DIRECT 分开授权。',
 gaussCnGuideSlot:'查询专用逻辑复制槽',gaussCnGuideSlotHelp:'先在 CN 列出当前库的 mppdb_decoding 槽。确认槽专用于此任务，再把实际槽名填到上方。',
 gaussCnGuideCsn:'CN 的槽记录可能只有占位信息。通过下方 SQL 核对各主 DN。填写槽名后只查该槽，留空则列出当前库的候选槽。首次启动前，每个主 DN 应有一行，active 为 false，confirmed_csn 为相同的非零值。首次配置使用这个十进制值。',
 gaussCnGuideCreate:'没有专用槽时，由 DBA 创建',
 gaussCnGuideCreateHelp:'以下语句会创建槽。请 DBA 在源数据库的 CN 上将 rm_orders_cn 换成这次任务的专用槽名，保留输出顺序 1。',
 gaussCnGuidePort:'确认 CN 复制端口',
 gaussCnGuidePortHelp:'SHOW port 查看当前 CN 的 SQL 端口。向导留空时，Worker 默认在已保存的连接端口上加 1。',
 gaussCnGuideDefaultPort:'按当前连接计算的默认复制端口为 {port}。',gaussCnGuideCustomPort:'任务将使用填写的复制端口 {port}。',
 gaussCnObservedSqlPort:'服务器报告的 SQL 端口为 {port}。',
 gaussCnGuideWorker:'请 DBA 确认实际开放的复制端口（haPort）。如果经过代理或端口映射，请填写 Worker 实际可达的端口，并从 Worker 所在节点检查连通性。',
 gaussCnGuideCopy:'复制 SQL',gaussCnGuideCopied:'已复制。',gaussCnGuideCopyFailed:'请选中 SQL 后手动复制。',
 gaussCnSlotHint:'各主 DN 的初始 CSN 一致时，选择槽会自动带入该值。',gaussCnSlotNone:'未发现空闲候选槽。请让 DBA 在此 CN 上准备 mppdb_decoding 专用槽，输出顺序使用 1。',
 gaussCnSlotCsnUnverified:'初始 CSN 待核对',
 gaussCnSlotVerified:'各主 DN 已核对一致，当前槽的初始 CSN 为 {csn}。',
 gaussCnSlotObserved:'CN 自己返回 {csn}。还需核对各主 DN。',
 gaussCnPositionHelp:'填此槽在各主 DN 上一致的 confirmed_csn，只填原样的十进制数字。建槽 SQL 里的 1 是输出顺序。',
 gaussCnPinnedFirstAddress:'CN 增量固定使用已保存连接的第一个地址，读取和复制使用同一个 CN。',
 GAUSSDB_CDC_CONFIG_INVALID:'请核对源端模式、专用槽名和选中的源表。集中式或直连 DN 增量需要单一地址。',
 GAUSSDB_CDC_SINGLE_ADDRESS_REQUIRED:'当前采集模式需要单一地址。请使用直接指向该节点的已保存连接。',
 GAUSSDB_CDC_CN_FIRST_ADDRESS_UNAVAILABLE:'首个地址不可达。请检查 Worker 网络或将可达的 CN 设为连接的第一个地址。仍可使用其他地址读取全量。',
 gaussCnInputPositionMismatch:'请输入已选槽核对通过的初始 CSN {csn}。',
 gaussCnSlotNeedsDn:'已找到此槽。请在下方核对各主 DN 的槽位，获得一致的初始 CSN 后再填写。',
 gaussCnIncrementalHelp:'从专用 CSN 槽读取跨 DN 的事务。请准备空源表和匹配的 PostgreSQL 空目标表。',
 gaussCnFullHelp:'在同一 CN 快照中读取所选表，按该快照的 CSN 接续跨 DN 增量。',
 GAUSSDB_CDC_CSN_INVALID:'请输入复制槽初始 CSN 的非零十进制值。',
 GAUSSDB_CDC_CN_GTM_LITE_REQUIRED:'CN 强一致解码要求 GTM-lite。',
 GAUSSDB_CDC_CN_DECODING_DISABLED:'CN 解码已在实例上禁用。请由 DBA 联系华为核对版本和配置。',
 GAUSSDB_CDC_CN_DN_CHECK_DENIED:'当前账号无法通过 CN 核对各主 DN 的槽位。请让 DBA 提供可执行此只读检查的采集账号。',
 GAUSSDB_CDC_CN_DN_SLOTS_UNVERIFIED:'请让 DBA 核对 CN 创建的 CSN 槽是否已覆盖所有主 DN。',
 GAUSSDB_CDC_CN_SLOT_MISSING:'当前库未找到指定 CSN 槽。请让 DBA 在 CN 上确认槽名和输出顺序。',
 GAUSSDB_CDC_SNAPSHOT_CSN_CHANGED:'无法证明所有表使用同一个 CN 快照。任务保存原槽位，等待重新校验。',

 gaussDetectedDn:'已识别分布式数据节点（DN）。此入口采集当前 DN。整库全量和集群增量请选择 CN。',
 gaussIncrementalUnavailable:'增量需要受支持的 B/UTF8 主库及逻辑 WAL。请查看源端条件。',gaussSlotReadFailed:'无法读取槽目录。请让 DBA 核对该数据库的专用 LSN 槽，然后填写槽名和起点。',
 gaussSlotHint:'选择已有空闲槽后自动填入该槽当前确认的 LSN。新任务请使用 DBA 为本任务准备的专用槽。',
 gaussSlotNone:'当前库没有可用的空闲 LSN 槽。请让 DBA 在此库准备 mppdb_decoding 专用槽。',gaussScopeLoading:'正在读取范围内的表…',
 gaussScopeInvalidNames:'范围包含无法用于映射的 Schema 名称。请单独选择同步对象。',gaussScopeEmpty:'选中的范围内没有可同步的表。',gaussScopePageInvalid:'目录分页未能完成。请重试读取范围。',
 gaussScopeTableCount:'已从目录解析的表数',gaussScopeResolve:'继续时从目录读取当前业务表，新建的表需重新配置。',GAUSSDB_SLOT_CATALOG_UNAVAILABLE:'读取逻辑复制槽目录失败。请用任务源端账号运行下方核对 SQL，再重新探测。',
 gaussSourceProfile:'源端采集模式',gaussCentralizedIncremental:'仅增量 · 集中式 B（实验）',
 gaussCentralizedFullAndIncremental:'全量和增量 · 集中式 B（实验）',
 gaussDataNode:'DN 节点名',gaussDistributedIncremental:'仅增量 · 分布式直连 DN（实验）',
 gaussCentralizedIncrementalHelp:'使用 505.2.1.SPC0800 集中式 B/UTF8 主库。选择空测试表，填写独占逻辑槽及其原始 LSN。',
 gaussCentralizedFullHelp:'使用集中式 B/UTF8 主库和新建的独占逻辑槽。从创建槽起暂停所选源表的写入，直到首次快照完成。无主键行存表需要完整旧行，Ustore 支持默认复制标识，Astore 需要 REPLICA IDENTITY FULL。',
 gaussDistributedIncrementalHelp:'每个任务直连一个主 DN，使用该节点独立的 LSN 槽与消息目标。跨 DN 事务合并需要单独验证。',
 GAUSSDB_CDC_DIRECT_DN_REQUIRED:'请选择直接连接主 DN 的地址，并填写该 DN 的节点名。协调节点地址用于全量。',
 GAUSSDB_CDC_BASELINE_SLOT_HAS_CHANGES:'逻辑槽已有选中表的变更，无法证明全量切点。请协调 DBA 在暂停这些表写入后，为新基线准备独占槽。',
 GAUSSDB_CDC_BASELINE_WAL_UNAVAILABLE:'无法读取用于核对全量起点的 WAL 位点。请让 DBA 检查当前内核与账号能否只读查询 WAL 写入和刷盘位置。',
 GAUSSDB_CDC_BASELINE_WAL_NOT_FLUSHED:'源库 WAL 尚未刷盘，任务会重试。若持续出现，请让 DBA 查看 WAL 写入和刷盘进度。',
 GAUSSDB_CDC_BASELINE_SNAPSHOT_MISSING:'持久日志缺少首次快照。请让 RivoMesh 运维核对任务日志和首次快照的备份。',
 gaussCentralizedConnectionMismatch:'已选连接不匹配集中式 B 增量档案。请核对拓扑和内核版本，或选择「仅全量」。',
 gaussIncrementalTableSelection:'请从库表目录明确选择源表。此档案的 Schema 和表名须为小写字母、数字或下划线。',
 gaussExistingTargetHint:'请预先创建匹配的 PostgreSQL 空目标表。',
 gaussTargetBaselineHint:'独立测试任务从空基线开始，使用源槽原始 LSN。',
 GAUSSDB_CDC_START_LSN_INVALID:'请输入非零 LSN，例如 0/16B6E40。'
});
Object.assign(messages.en, {
 "gaussLsnGuideTitle": "LSN slot verification SQL",
 "gaussLsnGuideHelp": "Run this read-only query in the selected database with the task’s source login. An idle LSN slot reports zero or null confirmed_csn. Its starting position is confirmed_flush.",
 "gaussLsnPositionHelp": "Enter the task’s dedicated LSN slot confirmed_flush, for example 0/16B6E40.",
 "gaussLsnSlotVerified": "The selected slot has confirmed LSN {lsn}.",
 "gaussSlotNotFound": "This slot name was not visible in the current database. Check the name, database, and mppdb_decoding plugin.",
 "gaussSlotPartialInventory": "Only part of the slot catalog is shown. Use the verification SQL to find the dedicated slot.",
 "gaussProbeAuth": "The source rejected the login. Verify the saved source credentials and detect again.",
 "gaussProbeNetwork": "The executor could not reach the source. Check the address, port, and network.",
 "gaussProbeRevision": "The connection changed. Select its latest revision and detect again.",
 "gaussProbeRole": "Enable the source role and save its credentials before detecting again.",
 "GAUSSDB_SLOT_PROBE_CN_SETTINGS_UNAVAILABLE": "The CN’s GTM and decoding settings could not be read. Ask the DBA to check the connection and setting visibility.",
 "GAUSSDB_REPLICATION_ATTRIBUTE_MISSING": "The source login lacks REPLICATION or equivalent privileges. Slot visibility, creation and log consumption require separate checks.",
 "GAUSSDB_SLOT_PROBE_PROFILE_UNSUPPORTED": "Slot detection is unavailable for this instance profile. Verify the connected node and kernel.",
 "GAUSSDB_SLOT_PROBE_PRIMARY_REQUIRED": "The connection could not be verified as a writable primary. Use a primary or writable CN.",
 "GAUSSDB_SLOT_PROBE_UTF8_REQUIRED": "This capture profile accepts UTF8. Distributed capture also accepts SQL_ASCII with UTF8 validation.",
 "gaussSqlAsciiInfo": "Source text in this SQL_ASCII database is validated as UTF8.",
 "GAUSSDB_CDC_CLIENT_UTF8_REQUIRED": "This SQL_ASCII source requires UTF8 client encoding. Check the connection’s characterEncoding setting.",
 "GAUSSDB_CDC_SOURCE_TEXT_NOT_UTF8": "The source returned bytes that cannot be decoded as UTF8. Preserve the replication slot and durable checkpoint and review the source data encoding.",
 "GAUSSDB_SLOT_PROBE_CENTRALIZED_B_REQUIRED": "Centralized capture requires a B-compatible database. Check the database compatibility mode.",
 "GAUSSDB_SLOT_PROBE_COMPATIBILITY_UNSUPPORTED": "The database compatibility mode is outside the distributed capture profile.",
 "GAUSSDB_SLOT_PROBE_KERNEL_UNSUPPORTED": "The source kernel is outside the supported capture profile. Check the version under Check source requirements.",
 "GAUSSDB_SLOT_PROBE_LOGICAL_WAL_REQUIRED": "Ask the DBA to verify logical decoding settings. This profile requires wal_level=logical.",
 "GAUSSDB_SLOT_PROBE_FOUND_CSN": "The catalog contains CSN slots. Ask the DBA for a dedicated idle LSN slot and verify confirmed_flush.",
 "GAUSSDB_SLOT_PROBE_FOUND_LSN": "The catalog contains LSN slots. CN capture requires a dedicated idle CSN slot created with output order 1.",
 "GAUSSDB_SLOT_PROBE_ACTIVE": "A slot of the required type is in use. Verify its owner and select an idle slot dedicated to this task.",
 "GAUSSDB_SLOT_PROBE_POSITION_UNAVAILABLE": "The slot lacks a confirmed position or retained WAL start. Ask the DBA to check whether it is ready.",
 "GAUSSDB_SLOT_PROBE_CSN_MISMATCH": "The observed CSNs differ. Verify that the identically named slot agrees on the CN and primary DNs before continuing.",
 "GAUSSDB_SLOT_PROBE_CATALOG_DENIED": "The source login cannot read the slot catalog. Run the verification SQL with the same login and ask the DBA to review its permissions.",
 "GAUSSDB_SLOT_PROBE_CATALOG_UNSUPPORTED": "The kernel’s slot catalog function or columns are incompatible with this probe. Verify the kernel and capture profile.",
 "GAUSSDB_SLOT_PROBE_DN_UNSUPPORTED": "The CN rejected the cross-DN query form. Ask the DBA to verify EXECUTE DIRECT support and restrictions.",
 "GAUSSDB_SLOT_PROBE_DN_UNAVAILABLE": "The CN could not retrieve primary DN slots. Use the wizard SQL to check DN reachability and slot visibility.",
 "GAUSSDB_SLOT_PROBE_TIMEOUT": "Slot detection timed out. Check reachability from the executor and detect again."
});
Object.assign(messages.en,{
 gaussScopeDatabase:'Entire database',gaussScopeSchemas:'Selected schemas',gaussDedicatedSlot:'I confirm this slot is dedicated to this task',
 gaussPickConnection:'Select a source connection to detect its topology and available sync modes.',gaussDetecting:'Checking the GaussDB source…',
 gaussProbeAgain:'Detect again',gaussProbeFailed:'Could not identify the source topology. Check the source and retry detection.',gaussModeUnavailable:'This source connection does not support the selected sync mode.',
 gaussDetectedCentralized:'Centralized GaussDB detected.',gaussDetectedStandalone:'Standalone GaussDB detected. Snapshot only is available.',
 gaussDetectedCoordinator:'Distributed coordinator (CN) detected. Cluster-wide changes use the experimental CSN stream.',
 gaussReplicationPort:'CN replication port (optional)',gaussReplicationPortDefault:'Defaults to SQL port + 1',gaussStartCsn:'Initial CSN (decimal)',
 gaussFieldHowTo:'How to find: {field}',
 gaussFieldSlotQuery:'Find an existing slot (read-only)',
 gaussFieldSlotCreate:'Create a dedicated replication slot',
 gaussFieldCheckLsn:'Verify the new slot and read its starting LSN (read-only)',
 gaussFieldCheckCsn:'Verify the slot and read its initial CSN on each primary DN (read-only)',
 gaussSlotProvision:'Create and fill automatically',
 gaussSlotManual:'Show manual slot SQL',
 gaussSlotProvisionHelp:'No eligible idle slot was found. Use the source login to create one dedicated to this task.',
 gaussSlotProvisionBusy:'Creating and checking replication slot {slot}…',
 gaussSlotProvisionError:'Could not create or verify replication slot {slot}.',
 gaussSlotProvisionReady:'Dedicated slot {slot} was created and checked. The starting position is filled in.',
 gaussSlotProvisionWait:'Wait for the slot to be created and checked.',
 GAUSSDB_SLOT_CREATE_PERMISSION_DENIED:'This source login lacks slot creation privileges. Use an account with SYSADMIN, REPLICATION, or inherited gs_role_replication privileges to run the SQL below.',
 GAUSSDB_SLOT_CREATE_SOURCE_CHANGED:'The database or topology differs from the earlier check. Select the database used by the saved connection and detect it again.',
 GAUSSDB_SLOT_CREATE_BUSY:'A replication slot is being prepared for this source database. Check the same slot name again shortly.',
 GAUSSDB_SLOT_CREATE_INVENTORY_INCOMPLETE:'The slot inventory is incomplete. Check the available slots with the read-only SQL.',
 GAUSSDB_SLOT_CREATE_CANDIDATE_AVAILABLE:'A fresh check found an idle slot. Verify its ownership before selecting it.',
 GAUSSDB_SLOT_CREATE_PARTIAL:'The slot exists on only some primary DNs. Ask the DBA to check its ownership and placement.',
 GAUSSDB_SLOT_CREATE_UNCONFIRMED:'The database did not confirm the result. Check the slot with the SQL below. Retrying checks the same slot name.',
 GAUSSDB_SLOT_CREATE_CAPACITY:'The instance has reached its slot or connection limit. Check existing slots and max_replication_slots.',
 GAUSSDB_SLOT_CREATE_UNSUPPORTED:'The source rejected this slot creation interface. Check the kernel version and capture mode.',
 gaussFieldCreateLsnSlot:'Run this on the writable primary of the current source database with a login that has replication privileges. Replace {slot} with the name dedicated to this task and keep output order 0. Detect the slot again and use its confirmed_flush as the initial LSN.',
 gaussFieldCreateCnSlot:'Run this on the CN of the current source database with a login that has replication privileges. Replace {slot} with the name dedicated to this task and keep output order 1. Detect the slot again and use the confirmed_csn shared by all primary DNs.',
 gaussFieldCnSlot:'Connect to the same CN and database with the task’s source login. Find the dedicated slot’s slot_name, then verify it on the primary DNs.',
 gaussFieldLsnSlot:'Connect to the selected database with the task’s source login. Enter the slot_name of a dedicated idle LSN slot with active=false and a zero or null confirmed_csn.',
 gaussFieldCsn:'The CN can report a NULL confirmed_csn. Run the query on the same CN and database to check the primary DNs. The wizard fills the value when each primary DN reports the same idle slot, a valid restart_lsn, and the same nonzero decimal confirmed_csn.',
 gaussFieldLsnMissing:'The wizard leaves the start blank if confirmed_flush or restart_lsn is NULL. Ask the DBA to prepare a dedicated mppdb_decoding slot with output_order = 0 on the connected primary in the source database, then probe again. Use confirmed_flush as the start.',
 gaussCnGuideTitle:'CN replication setup and check SQL',
 gaussCnGuideConnection:'In DBeaver or gsql, connect to the same CN and source database as the task using its source login. Run the read-only statements individually.',
 gaussCnGuideDn:'Check access to the primary DNs',gaussCnGuideDnHelp:'Run the complete EXECUTE DIRECT statement. Expect one name per primary DN.',
 gaussCnGuidePermission:'If access is denied, give the error and the value below to your DBA. REPLICATION and EXECUTE DIRECT permissions are granted separately.',
 gaussCnGuideSlot:'Find a dedicated replication slot',gaussCnGuideSlotHelp:'List the mppdb_decoding slots in the source database on the CN. Confirm the slot is dedicated to this task and enter its name above.',
 gaussCnGuideCsn:'The CN catalog may only contain placeholder entries. Check the primary DNs below. Enter a slot name to filter the query, or leave it blank to list candidates. Before the first start, expect one row per primary DN, active=false, and the same nonzero confirmed_csn. Use that decimal value for the initial CSN.',
 gaussCnGuideCreate:'Have the DBA create a slot if needed',
 gaussCnGuideCreateHelp:'This statement creates a slot. Ask your DBA to run it on the source database CN after replacing rm_orders_cn with the task’s dedicated slot name. Keep output order 1.',
 gaussCnGuidePort:'Confirm the CN replication port',
 gaussCnGuidePortHelp:'SHOW port reports the CN SQL port. If this field is blank, the worker adds 1 to the port in the saved connection.',
 gaussCnGuideDefaultPort:'The saved connection gives a default replication port of {port}.',gaussCnGuideCustomPort:'The task will use replication port {port}.',
 gaussCnObservedSqlPort:'The server reports SQL port {port}.',
 gaussCnGuideWorker:'Ask the DBA to confirm the exposed replication port (haPort). With a proxy or port mapping, enter the port reachable from the worker and check connectivity from that node.',
 gaussCnGuideCopy:'Copy SQL',gaussCnGuideCopied:'Copied.',gaussCnGuideCopyFailed:'Select and copy the SQL manually.',
 gaussCnSlotHint:'Selecting a slot fills the initial CSN when all primary DNs agree.',gaussCnSlotNone:'No idle candidate slot was found. Ask the DBA for a dedicated mppdb_decoding slot with output order 1 on this CN.',
 gaussCnSlotCsnUnverified:'Initial CSN unverified',
 gaussCnSlotVerified:'All primary DNs agree. This slot’s initial CSN is {csn}.',
 gaussCnSlotObserved:'The CN reports {csn}. Check the primary DNs as well.',
 gaussCnPositionHelp:'Enter the exact decimal confirmed_csn shared by all primary DNs for this slot. The 1 in the create-slot SQL is the output order.',
 gaussCnPinnedFirstAddress:'CN CDC uses the first configured address for both SQL reads and replication.',
 GAUSSDB_CDC_CONFIG_INVALID:'Check the source mode, dedicated slot name, and selected tables. Centralized or direct-DN CDC requires one address.',
 GAUSSDB_CDC_SINGLE_ADDRESS_REQUIRED:'This CDC mode requires one address. Select a saved connection that goes directly to the node.',
 GAUSSDB_CDC_CN_FIRST_ADDRESS_UNAVAILABLE:'The first address is unreachable. Check the worker network or put a reachable CN first. Other addresses can still serve full loads.',
 gaussCnInputPositionMismatch:'Enter the verified initial CSN for this slot, {csn}.',
 gaussCnSlotNeedsDn:'The slot was found. Check the slot on each primary DN below and enter their shared initial CSN.',
 gaussCnIncrementalHelp:'Capture transactions across data nodes from a dedicated CSN slot. Prepare empty source tables and matching empty PostgreSQL tables.',
 gaussCnFullHelp:'Read selected tables in one coordinator snapshot and capture later transactions from the corresponding CSN.',
 GAUSSDB_CDC_CSN_INVALID:'Enter the nonzero initial slot CSN in decimal.',
 GAUSSDB_CDC_CN_GTM_LITE_REQUIRED:'Coordinator decoding requires GTM-lite.',
 GAUSSDB_CDC_CN_DECODING_DISABLED:'Coordinator decoding is disabled. Ask the DBA and Huawei to check version and settings.',
 GAUSSDB_CDC_CN_DN_CHECK_DENIED:'The login cannot verify slot positions on the data nodes. Ask the DBA for a login that can run the read-only check through the CN.',
 GAUSSDB_CDC_CN_DN_SLOTS_UNVERIFIED:'Ask the DBA to confirm that the CN-created CSN slot exists on every primary DN.',
 GAUSSDB_CDC_CN_SLOT_MISSING:'The requested CSN slot is missing. Ask the DBA to verify the slot name and output order.',
 GAUSSDB_CDC_SNAPSHOT_CSN_CHANGED:'The coordinator did not prove a common snapshot for all tables. The source slot is retained for a new check.',

 gaussDetectedDn:'Distributed data node (DN) detected. This endpoint captures this data node. Use a CN for whole-database snapshots or cluster-wide changes.',
 gaussIncrementalUnavailable:'Change capture requires a supported B/UTF8 primary with logical WAL. Check source readiness.',
 gaussSlotReadFailed:'Could not read the slot catalog. Ask the DBA for the dedicated LSN slot and enter its name and position.',
 gaussSlotHint:'Selecting an idle slot fills its confirmed LSN. Use a slot dedicated to this task.',
 gaussSlotNone:'No idle LSN slot was found. Ask the DBA to prepare a dedicated mppdb_decoding slot in this database.',gaussScopeLoading:'Reading tables in the selected scope…',
 gaussScopeInvalidNames:'This range contains a schema name that cannot be mapped. Select the objects individually.',gaussScopeEmpty:'There are no eligible tables in the selected scope.',gaussScopePageInvalid:'The catalog returned a repeated page. Retry loading the scope.',
 gaussScopeTableCount:'Tables resolved from the catalog',gaussScopeResolve:'Continue to load current business tables from the catalog. Configure newly created tables separately.',GAUSSDB_SLOT_CATALOG_UNAVAILABLE:'Could not read the logical slot catalog.',
 gaussSourceProfile:'Source capture mode',gaussCentralizedIncremental:'Incremental only · centralized B (experimental)',
 gaussCentralizedFullAndIncremental:'Snapshot and incremental · centralized B (experimental)',
 gaussDataNode:'DN name',gaussDistributedIncremental:'Incremental only · direct distributed DN (experimental)',
 gaussCentralizedIncrementalHelp:'Use a centralized 505.2.1.SPC0800 B/UTF8 primary. Select empty test tables and enter the dedicated slot and its original LSN.',
 gaussCentralizedFullHelp:'Use a centralized B/UTF8 primary and a new dedicated slot. Pause writes to the selected tables from slot creation until the first snapshot completes. Tables without a primary key need full old rows. Ustore supports the default replica identity. Astore requires REPLICA IDENTITY FULL.',
 gaussDistributedIncrementalHelp:'Connect one task directly to each primary DN. Use its own LSN slot and messaging destination. Merging cross-DN transactions requires separate qualification.',
 GAUSSDB_CDC_DIRECT_DN_REQUIRED:'Select a direct primary DN endpoint and enter its node name. Use coordinator endpoints for snapshots.',
 GAUSSDB_CDC_BASELINE_SLOT_HAS_CHANGES:'The slot already has changes for selected tables. Ask the DBA to prepare a new slot for the baseline while those writes are paused.',
 GAUSSDB_CDC_BASELINE_WAL_UNAVAILABLE:'The WAL boundary could not be verified. Ask the DBA to check read access to the WAL insert and flush positions for this kernel.',
 GAUSSDB_CDC_BASELINE_WAL_NOT_FLUSHED:'Source WAL has not flushed yet. The task will retry. If it persists, ask the DBA to check WAL insert and flush progress.',
 GAUSSDB_CDC_BASELINE_SNAPSHOT_MISSING:'The task journal is missing the initial snapshot. Ask RivoMesh operations to check the journal and snapshot backups.',
 gaussCentralizedConnectionMismatch:'The selected connection does not match the centralized B capture profile. Verify the topology and kernel or select Snapshot only.',
 gaussIncrementalTableSelection:'Select source tables from the catalog. This profile requires lowercase identifiers using letters, digits or underscores.',
 gaussExistingTargetHint:'Pre-create empty matching PostgreSQL destination tables.',
 gaussTargetBaselineHint:'This independent test task uses an empty baseline and the original source slot LSN.',
 GAUSSDB_CDC_START_LSN_INVALID:'Enter a nonzero LSN, such as 0/16B6E40.'
});
Object.assign(messages.zh,{gaussDbDatabase:'GaussDB 数据库',gaussDbSourceRequirements:'GaussDB 的已验收单机、集中式主库和分布式协调节点支持仅全量。请选择数据库和读取范围。',GAUSSDB_SOURCE_SNAPSHOT_ONLY:'此 GaussDB 档案仅支持全量。请将所有目标设为仅全量。'});
Object.assign(messages.en,{gaussDbDatabase:'GaussDB database',gaussDbSourceRequirements:'Qualified standalone servers, centralized primaries and distributed GaussDB coordinators support snapshot-only tasks. Select the database and the tables to read.',GAUSSDB_SOURCE_SNAPSHOT_ONLY:'This GaussDB profile supports snapshots. Set every destination to Snapshot only.'});
Object.assign(messages.zh,{
 GAUSSDB_SOURCE_TOPOLOGY_UNQUALIFIED:'请让 DBA 核对连接拓扑。通过 CN 运行仅全量，或使用主 DN 直连地址配置实验性仅增量。',
 GAUSSDB_DISTRIBUTED_COORDINATOR_REQUIRED:'请 GaussDB DBA 确认拓扑。分布式实例需使用固定协调节点（CN）地址，并允许源端账号读取节点目录。',
 GAUSSDB_CENTRALIZED_SNAPSHOT_PROFILE_UNSUPPORTED:'请 GaussDB DBA 核对源端是否为 505.2.1.SPC0800、B 兼容、UTF8 的集中式主库。',
 GAUSSDB_CDC_REQUIRES_EXISTING_POSTGRES_TARGET:'请选择 PostgreSQL，并将所有目标设为相同的同步模式。仅增量需要匹配的空目标表和「使用已有结构」。',
 GAUSSDB_CDC_EMPTY_SOURCE_BASELINE_REQUIRED:'所选源表已有数据。本实验档案从空基线开始，请使用专用空测试表及其原始逻辑槽起点。',
 GAUSSDB_CDC_FULL_ROW_TABLE_REQUIRED:'当前采集档案要求源表使用 REPLICA IDENTITY FULL。在「检查采集恢复」核对具体表和条件。',
 GAUSSDB_CDC_REGULAR_ROW_TABLE_REQUIRED:'请选择普通持久行存表。检查表是否存在、是否属于分区或继承结构，以及当前采集档案支持的存储类型。',
 GAUSSDB_CDC_REPLICA_IDENTITY_UNSUPPORTED:'请让 DBA 核对该表的复制标识。集中式采集使用 REPLICA IDENTITY DEFAULT 或 FULL，Astore 无主键表需要 FULL。',
 GAUSSDB_CDC_OLD_PRIMARY_KEY_MISSING:'更新或删除日志未提供完整的旧主键。请核对源表主键及解码输出，再从原日志位点恢复。',
 GAUSSDB_CDC_TEXT_TUPLE_INVALID:'源端返回了当前无法安全识别的文本变更格式。请核对 GaussDB 内核和 mppdb_decoding 解码格式。',
 GAUSSDB_CDC_ROW_SECURITY_UNSUPPORTED:'该源表启用了行级安全策略，无法确认空基线。请选择专用测试表。',
 GAUSSDB_CDC_PRIMARY_KEY_REQUIRED:'请 DBA 核对源表主键。本实验档案只采集有主键的表。',
 GAUSSDB_CDC_KEYLESS_BASELINE_REQUIRED:'无主键表需要先记录快照行的身份。请使用全量和增量，或在当前采集任务中选择有主键的表。',
 GAUSSDB_CDC_KEYLESS_FULL_IDENTITY_REQUIRED:'无主键表的更新和删除依赖完整旧行。请让 DBA 核对存储类型。Astore 表需要设置 REPLICA IDENTITY FULL。',
 GAUSSDB_CDC_COLUMN_TYPE_UNSUPPORTED:'源表包含该档案未支持的字段类型。请检查表结构和支持的字段。',
 GAUSSDB_CDC_CENTRALIZED_REQUIRED:'该实验性采集方式使用集中式 GaussDB 主节点。请让 DBA 确认实例拓扑和数据库入口。',
 GAUSSDB_CDC_START_SLOT_MISMATCH:'配置的初始位点与专用槽的确认位点不一致。请用源端向导的 SQL 核对当前数据库及槽位。',
 GAUSSDB_CDC_SLOT_AHEAD_OF_JOURNAL:'源库逻辑槽的确认位点超过任务要求的起点或持久断点。增量采集已阻断，以避免跳过尚未确认同步的事务。',
 GAUSSDB_CDC_FULL_ROW_IMAGE_REQUIRED:'变更记录缺少完整的旧行或新行。请让 DBA 核对源表的复制标识及逻辑解码结果。',
 GAUSSDB_CDC_DEVELOPER_UNAVAILABLE:'此 GaussDB 开发版关闭了逻辑解码。使用仅全量模式，或让 DBA 提供支持逻辑解码的集中式测试实例。'
});
Object.assign(messages.en,{
 GAUSSDB_SOURCE_TOPOLOGY_UNQUALIFIED:'Ask the DBA to confirm the connection topology. Use a coordinator for snapshot-only or connect directly to a primary DN for experimental incremental capture.',
 GAUSSDB_DISTRIBUTED_COORDINATOR_REQUIRED:'Ask the GaussDB DBA to confirm the topology. Distributed instances require a fixed coordinator endpoint and a source account that can read the node catalog.',
 GAUSSDB_CENTRALIZED_SNAPSHOT_PROFILE_UNSUPPORTED:'Ask the GaussDB DBA to verify the centralized primary uses kernel 505.2.1.SPC0800, B compatibility mode and UTF8.',
 GAUSSDB_CDC_REQUIRES_EXISTING_POSTGRES_TARGET:'Choose PostgreSQL and use the same sync mode on all destinations. Incremental only requires matching empty tables and Use existing structure.',
 GAUSSDB_CDC_EMPTY_SOURCE_BASELINE_REQUIRED:'The selected source tables contain data. Use dedicated empty test tables and the original slot position.',
 GAUSSDB_CDC_FULL_ROW_TABLE_REQUIRED:'This capture profile requires REPLICA IDENTITY FULL. Open Review capture recovery for the affected table and current check.',
 GAUSSDB_CDC_REGULAR_ROW_TABLE_REQUIRED:'Select regular persistent row-store tables. Verify table existence, partitioning or inheritance, and storage support for this capture profile.',
 GAUSSDB_CDC_REPLICA_IDENTITY_UNSUPPORTED:'Check the table’s replica identity. Centralized capture uses DEFAULT or FULL, and Astore tables without a primary key require FULL.',
 GAUSSDB_CDC_OLD_PRIMARY_KEY_MISSING:'An update or delete lacks the complete old primary key. Verify the source key and decoding output before resuming from the saved position.',
 GAUSSDB_CDC_TEXT_TUPLE_INVALID:'This source returned an unsupported text change format. Verify the GaussDB kernel and mppdb_decoding output.',
 GAUSSDB_CDC_ROW_SECURITY_UNSUPPORTED:'Row-level security prevents verification of the empty source baseline. Select a dedicated test table.',
 GAUSSDB_CDC_PRIMARY_KEY_REQUIRED:'Ask the DBA to verify the source primary key. This experimental profile captures tables with primary keys.',
 GAUSSDB_CDC_KEYLESS_BASELINE_REQUIRED:'A table without a primary key needs a snapshot to establish row identities. Use snapshot and incremental mode or select tables with primary keys.',
 GAUSSDB_CDC_KEYLESS_FULL_IDENTITY_REQUIRED:'Updates and deletes on a table without a primary key require full old rows. Ask the DBA to verify the storage type. For Astore, set REPLICA IDENTITY FULL.',
 GAUSSDB_CDC_COLUMN_TYPE_UNSUPPORTED:'A source column type is unsupported. Review the table structure and supported types.',
 GAUSSDB_CDC_CENTRALIZED_REQUIRED:'The experimental capture profile uses a centralized GaussDB primary. Ask the DBA to confirm the topology and database endpoint.',
 GAUSSDB_CDC_START_SLOT_MISMATCH:'The configured start differs from the dedicated slot’s confirmed position. Use the source wizard’s SQL to check the database and slot.',
 GAUSSDB_CDC_SLOT_AHEAD_OF_JOURNAL:'The source slot has confirmed a position beyond the task’s required start or durable checkpoint. Capture stopped to avoid skipping transactions that may still need to be replicated.',
 GAUSSDB_CDC_FULL_ROW_IMAGE_REQUIRED:'A change lacks a complete old or new row. Ask the DBA to check the source table’s replica identity and the decoded records.',
 GAUSSDB_CDC_DEVELOPER_UNAVAILABLE:'This GaussDB Developer build disables logical decoding. Use snapshot-only mode or ask the DBA for a centralized test instance with logical decoding.'
});

translate();
restoreSession();

Object.assign(messages.zh,{
 wizardSelectedSourceDatabases:'源数据库',wizardWholeSourceDatabase:'整个数据库',
 perconaSourceRequirements:'仅全量可直接读取 InnoDB 表。增量使用 Percona 8.4 可写主库，需开启 GTID、ROW binlog 和完整行镜像。',
 wizardSourceDatabase:'源数据库',
 GBASE8S_SOURCE_OWNER_LOGIN_REQUIRED:'请选择此源连接账号拥有的表。',
 HIVE_SOURCE_TRANSACTIONAL_TABLE_REQUIRED:'请选择已启用事务的 Hive 表。',
 catalogSnapshotRequirements:'从连接目录选择整个业务库或指定表。该源端使用仅全量模式。',
 POLARDB_PRIMARY_ENDPOINT_REQUIRED:'PolarDB 目标端或日志连接需要可写主节点。请在「连接」换用 PolarDB 控制台的主地址，并重新检查。',
 wizardJournalStorageHelp:'Doris 和 ClickHouse 目标请搭配本地日志或独立事务数据库。目标回执仍保存在目标端。',
 CATALOG_SOURCE_SNAPSHOT_ONLY:'请选择仅全量模式。',
 CATALOG_SOURCE_SCOPE_UNAVAILABLE:'请核对业务库、选中的表及源端账号的读取权限。',
 CATALOG_SOURCE_TABLE_ENGINE_UNSUPPORTED:'源表引擎不在全量支持范围内。请在源端按表选择可读取的表。',
 CATALOG_SOURCE_IDENTITY_CHANGED:'连接后端和全量快照记录的后端不同。请核对源端地址后重试。'
});
Object.assign(messages.en,{
 wizardSelectedSourceDatabases:'Source databases',wizardWholeSourceDatabase:'Whole database',
 perconaSourceRequirements:'Full loads read InnoDB tables directly. Incremental capture requires a Percona 8.4 primary with GTID, ROW binlog and full row images.',
 wizardSourceDatabase:'Source database',
 GBASE8S_SOURCE_OWNER_LOGIN_REQUIRED:'Select tables owned by the saved source account.',
 HIVE_SOURCE_TRANSACTIONAL_TABLE_REQUIRED:'Select a Hive table with transactions enabled.',
 catalogSnapshotRequirements:'Select whole business databases or individual tables from the saved connection. This source supports full loads.',
 POLARDB_PRIMARY_ENDPOINT_REQUIRED:'A PolarDB destination or journal requires a writable primary. Update the saved connection with the primary endpoint from the PolarDB console and rerun the check.',
 wizardJournalStorageHelp:'Use local storage or a separate transactional database for Doris and ClickHouse tasks. Destination receipts stay on the destination.',
 CATALOG_SOURCE_SNAPSHOT_ONLY:'Select snapshot only.',
 CATALOG_SOURCE_SCOPE_UNAVAILABLE:'Check the databases, selected tables, and source read permissions.',
 CATALOG_SOURCE_TABLE_ENGINE_UNSUPPORTED:'The table engine is unavailable for full loads. Select supported source tables.',
 CATALOG_SOURCE_IDENTITY_CHANGED:'The source endpoint reached a different server than the recorded snapshot. Check the endpoint before retrying.'
});

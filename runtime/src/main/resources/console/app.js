'use strict';
const messages={
zh:{workspace:'工作空间',tasks:'同步任务',adapters:'连接器能力',localControl:'本机控制节点',previewScope:'当前：MySQL → Gauss / PostgreSQL',subtitle:'管理数据流、查看进度，并从故障处继续。',logout:'退出',newTask:'+ 新建任务',totalTasks:'全部任务',running:'运行中的 Worker',attention:'需要关注',pendingTransactions:'待应用事务',pipelines:'数据流',refresh:'每 3 秒更新',footer:'独立任务 · 持久断点 · 故障恢复',loginTitle:'连接你的工作空间',loginHelp:'输入访问令牌以建立短期安全会话，刷新页面可继续使用。',accessToken:'访问令牌',connect:'连接',createTitle:'创建同步任务',sourceHelp:'配置一个 MySQL 逻辑源。主备候选地址等高级配置可通过独立 YAML 文件加载。',taskId:'任务标识',sourceCluster:'逻辑源集群标识',sourceHost:'MySQL 地址',port:'端口',sourceDatabase:'源 database',replicationId:'复制客户端 serverId',username:'用户名',password:'密码',sourceRequirements:'需要 GTID、ROW/FULL 日志及受支持的有主键 InnoDB 表。新对象支持正在开发中。',targetHelp:'请选择 openGauss / GaussDB 或原生 PostgreSQL。已实测 openGauss 7 和 PostgreSQL 17；其他版本须先验收。',targetSchema:'目标业务 schema',metadataSchema:'管理 schema',passwordHelp:'支持 ${ENV_NAME} 密码引用；任务配置保存在服务端私有文件中。页面不会返回已存密码。',planHelp:'创建后先执行检查，再启动同步。只有启动才会创建缺失表和写入数据。',currentLimit:'当前每份任务为一个 database → 一个 Gauss / PostgreSQL 目标。已有目标首次要求为空；本次不会清空已有数据。',previous:'上一步',next:'下一步',saveTask:'保存任务',step0:'01 · 源库',step1:'02 · 数据库目标',targetType:'目标产品',step2:'03 · 检查计划',adapterHelp:'可用状态反映实际实现与验证。规划中的连接器不能作为当前可运行适配器。',emptyTitle:'让第一条数据流开始流动',emptyHelp:'连接 MySQL 与目标库，先检查，再开始迁移。',selectTask:'选择一个任务查看运行状态',start:'启动 / 重试',stop:'停止本机 Worker',pause:'暂停共享任务',resume:'修复后恢复',check:'检查连接与对象',phase:'同步阶段',sharedState:'共享运行状态',worker:'本机 Worker',copied:'已复制行数',table:'表',snapshot:'全量状态',complete:'完成',pending:'处理中',observed:'上次成功读取',history:'操作记录',position:'源断点与故障详情',scope:'停止只影响本机执行进程。暂停会写入同步日志，恢复后从原位点继续。',uninitialized:'任务尚未初始化。可以先检查，再启动。',stale:'当前状态读取失败；以下可能是上次成功读取的结果。',invalid:'未加载的配置文件',created:'任务已保存。建议先检查，然后启动。',accepted:'操作已接收，可在操作记录中查看执行结果。',UNAUTHORIZED:'令牌不正确或已失效。',REVISION_CHANGED:'任务刚被其他操作更新，请刷新后重试。',OPERATION_PENDING:'该任务还有正在执行的操作。',DESTINATION_OVERLAP:'目标业务 schema 与其他任务重叠，请使用独立 schema。',REPLICATION_SERVER_ID_COLLISION:'同一源上的任务必须使用不同的复制客户端 serverId。',TASK_EXISTS:'任务标识已经存在。',CONFIG_FILE_EXISTS:'同名配置文件已存在。',TASK_PAUSED_USE_RESUME:'任务已暂停。请修复原因后选择“修复后恢复”。',ERROR_GENERATION_CHANGED:'故障已经变化，旧恢复请求未执行。请检查最新错误。',CONFIG_INVALID:'配置格式或字段无效，请检查配置。',REQUEST_INVALID:'请求字段无效。',NOT_INITIALIZED:'尚未初始化',SHARED_PAUSED:'共享任务已暂停',LOCAL_PAUSED_NOT_INITIALIZED:'仅暂停本机：共享任务尚未初始化',LOCAL_STOPPED:'本机 Worker 已停止',RESUME_REQUESTED:'已允许恢复原失败事务',START_REQUESTED:'已保存启动意图',SQL:'数据库操作未完成，请检查连接、权限及错误码。',UNKNOWN:'操作未完成，请查看错误码与部署日志。'},
en:{workspace:'WORKSPACE',tasks:'Pipelines',adapters:'Adapter capabilities',localControl:'Local control node',previewScope:'Current: MySQL → Gauss / PostgreSQL',subtitle:'Move data, follow progress, and recover from interruptions.',logout:'Sign out',newTask:'+ New pipeline',totalTasks:'Total pipelines',running:'Running workers',attention:'Needs attention',pendingTransactions:'Pending transactions',pipelines:'Your pipelines',refresh:'UPDATES EVERY 3s',footer:'Isolated tasks · Durable checkpoints · Recovery',loginTitle:'Connect your workspace',loginHelp:'Enter an access token to establish a short-lived session that survives page reload.',accessToken:'Access token',connect:'Connect',createTitle:'Create a pipeline',sourceHelp:'Configure one logical MySQL source. Load independent YAML files for advanced topology settings.',taskId:'Task ID',sourceCluster:'Logical source cluster ID',sourceHost:'MySQL host',port:'Port',sourceDatabase:'Source database',replicationId:'Replication client serverId',username:'Username',password:'Password',sourceRequirements:'Requires GTID, ROW/FULL logging, and supported InnoDB tables with primary keys. New object support is in development.',targetHelp:'Select openGauss / GaussDB or native PostgreSQL. Tested on openGauss 7 and PostgreSQL 17; validate other versions first.',targetSchema:'Business schema',metadataSchema:'Metadata schema',passwordHelp:'${ENV_NAME} password references are supported. Configurations use private server files; stored passwords are never returned.',planHelp:'Check the configuration before starting. Only start creates missing tables and writes data.',currentLimit:'Currently one database → one Gauss / PostgreSQL target per task. Initial target tables must be empty; existing data is never cleared.',previous:'Back',next:'Continue',saveTask:'Save pipeline',step0:'01 · Source',step1:'02 · Database target',targetType:'Target product',step2:'03 · Review plan',adapterHelp:'Availability reflects actual implementation and validation. Planned adapters cannot be used yet.',emptyTitle:'Start your first data flow',emptyHelp:'Connect MySQL and your target, check the plan, then start.',selectTask:'Select a pipeline to inspect its progress',start:'Start / retry',stop:'Stop local worker',pause:'Pause shared task',resume:'Resume after repair',check:'Check connections & objects',phase:'Replication phase',sharedState:'Shared run state',worker:'Local worker',copied:'Copied rows',table:'Table',snapshot:'Snapshot',complete:'Complete',pending:'In progress',observed:'Last successful read',history:'Operations',position:'Source position & error details',scope:'Stop affects the local worker. Pause records the task state in the journal so it resumes from the original checkpoint.',uninitialized:'Not initialized yet. Check connections, then start.',stale:'Status read failed; displayed data may be from the last successful read.',invalid:'Configurations not loaded',created:'Pipeline saved. Check it before starting.',accepted:'Operation accepted. Follow its result in operation history.',UNAUTHORIZED:'The token is incorrect or expired.',REVISION_CHANGED:'The task changed. Refresh and retry.',OPERATION_PENDING:'Another operation is pending.',DESTINATION_OVERLAP:'Business schemas overlap another task. Use an independent schema.',REPLICATION_SERVER_ID_COLLISION:'Tasks on the same source need distinct replication client serverIds.',TASK_EXISTS:'Task ID already exists.',CONFIG_FILE_EXISTS:'A configuration file already uses this name.',TASK_PAUSED_USE_RESUME:'The task is paused. Repair it and choose Resume after repair.',ERROR_GENERATION_CHANGED:'A newer failure exists. The old resume request was rejected.',CONFIG_INVALID:'Invalid configuration or fields.',REQUEST_INVALID:'Invalid request fields.',NOT_INITIALIZED:'Not initialized',SHARED_PAUSED:'Shared task paused',LOCAL_PAUSED_NOT_INITIALIZED:'Local pause only: shared task is not initialized',LOCAL_STOPPED:'Local worker stopped',RESUME_REQUESTED:'Original failed transaction may resume',START_REQUESTED:'Start intent saved',SQL:'Database operation failed. Check connection, privileges, and error codes.',UNKNOWN:'Operation failed. Inspect the error code and deployment logs.'}
};
Object.assign(messages.zh,{OK:'检查通过',RUNNING:'运行中',STOPPED:'已停止',PAUSED:'已暂停',READY:'等待执行',PENDING:'进行中',SUCCEEDED:'成功',FAILED:'失败',SNAPSHOT:'全量同步',CATCHUP:'增量追平',STREAMING:'持续增量',RETRYING:'正在重试',WAITING_SOURCE:'等待源恢复',CRASH_LOOP:'反复退出',BACKOFF:'等待重启',QUEUED:'等待资源',AVAILABLE:'可用',VERIFIED:'已验证',PARTIALLY_VERIFIED:'部分验证',PLANNED:'规划中',SOURCE:'源端',SINK:'目标端',OPERATOR_PAUSED:'操作员已暂停',CONTROL_FAILED:'操作失败，请检查部署日志',STORAGE_ERROR:'持久目录读写失败，请检查磁盘和权限'});
Object.assign(messages.en,{OK:'Check passed',RUNNING:'Running',STOPPED:'Stopped',PAUSED:'Paused',READY:'Ready',PENDING:'Pending',SUCCEEDED:'Succeeded',FAILED:'Failed',SNAPSHOT:'Snapshot',CATCHUP:'Catch-up',STREAMING:'Streaming',RETRYING:'Retrying',WAITING_SOURCE:'Waiting for source',CRASH_LOOP:'Crash loop',BACKOFF:'Restart backoff',QUEUED:'Waiting for capacity',AVAILABLE:'Available',VERIFIED:'Verified',PARTIALLY_VERIFIED:'Partially verified',PLANNED:'Planned',SOURCE:'Source',SINK:'Target',OPERATOR_PAUSED:'Paused by operator',CONTROL_FAILED:'Operation failed; inspect deployment logs',STORAGE_ERROR:'Cannot write persistent storage; check disk and permissions'});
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
Object.assign(messages.zh,{nodeScope:'限定节点数',nodesVersion:'版本',nodesJvm:'JVM / CPU',nodesHeap:'堆容量',nodes:'节点目录',nodesReload:'刷新目录',nodesNext:'下一页节点',nodesHelp:'所有入口查询同一共享节点目录。当前任务操作仍在本机；节点观察不代表已实现远端控制或故障接管。',nodesStandalone:'单机模式：仅当前节点',nodesShared:'共享节点目录',nodesLocal:'当前入口',nodesObserved:'数据库观察时间',nodesObservedRatis:'目录观察时间',nodesVoters:'已提交投票节点',nodesQuorum:'写入所需多数派',nodesTransportTls:'双向 TLS',nodesCertificatesPinned:'已绑定节点证书',nodesTransportLocal:'回环网络',nodesHeartbeat:'最近心跳',nodesExpires:'租约到期',nodesEpoch:'注册代次',nodesCapacity:'任务 / 运行容量',nodesTasks:'本节点任务观察',nodesNoTasks:'暂无任务观察',nodesNoLease:'不适用（单机）',nodesUnknown:'未知',nodesRole:'控制器与 Worker',HEALTHY:'心跳有效',STALE:'心跳过期',CONTROL_STORE_UNAVAILABLE:'共享控制库不可达，无法确认节点状态。',NODE_REGISTRATION_FENCED:'当前节点注册已被其他进程替代，请检查重复 nodeId。'});
Object.assign(messages.en,{nodeScope:'Granted nodes',nodesVersion:'Version',nodesJvm:'JVM / CPU',nodesHeap:'Heap',nodes:'Node registry',nodesReload:'Refresh registry',nodesNext:'Next nodes',nodesHelp:'Every endpoint reads the shared registry. Task actions still run locally; observations do not provide remote control or failover.',nodesStandalone:'Standalone: current node only',nodesShared:'Shared node registry',nodesLocal:'Current endpoint',nodesObserved:'Database observation time',nodesObservedRatis:'Registry observation time',nodesVoters:'Committed voters',nodesQuorum:'Quorum required for writes',nodesTransportTls:'Mutual TLS',nodesCertificatesPinned:'Pinned peer certificates',nodesTransportLocal:'Loopback',nodesHeartbeat:'Last heartbeat',nodesExpires:'Lease expiry',nodesEpoch:'Registration epoch',nodesCapacity:'Task / running capacity',nodesTasks:'Local task observations',nodesNoTasks:'No task observations',nodesNoLease:'Not applicable (standalone)',nodesUnknown:'Unknown',nodesRole:'Controller and Worker',HEALTHY:'Heartbeat valid',STALE:'Heartbeat expired',CONTROL_STORE_UNAVAILABLE:'The shared control store is unavailable; node health cannot be confirmed.',NODE_REGISTRATION_FENCED:'This registration was replaced. Check duplicate nodeId settings.'});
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
let taskFilters={},selectedDestination='';
let remoteTask=null;
Object.assign(messages.zh,{filterTaskId:'任务 ID',filterOwner:'执行节点 ID',applyTaskFilter:'筛选任务',clearTaskFilter:'清除筛选',filteredTotal:'匹配的任务',noTaskMatch:'未找到匹配的任务',noTaskMatchHelp:'修改任务 ID 或执行节点再查询。',allTargets:'全部目标',targetBacklog:'待目标确认的日志事务'});
Object.assign(messages.en,{filterTaskId:'Task ID',filterOwner:'Execution node ID',applyTaskFilter:'Filter tasks',clearTaskFilter:'Clear filters',filteredTotal:'Matching tasks',noTaskMatch:'No matching tasks',noTaskMatchHelp:'Change the task ID or execution node and search again.',allTargets:'All destinations',targetBacklog:'Journal transactions awaiting destination acknowledgment'});

Object.assign(messages.zh,{nodeController:'管理入口',nodeAgent:'执行 Agent',OWNER_ROLE_REQUIRED:'所选节点只负责管理，不能执行任务，请选择执行 Agent。',TASK_OWNER_REQUIRED:'请指定执行 Agent。',CONTROLLER_OWNS_TASKS:'该节点仍拥有执行任务，请保留原节点和目录作为 Agent。',CONTROLLER_EXECUTION_DIRECTORY_NOT_EMPTY:'含执行任务的目录不能作为纯管理入口打开。'});
Object.assign(messages.en,{nodeController:'Management entry',nodeAgent:'Execution Agent',OWNER_ROLE_REQUIRED:'This node only serves management. Choose an execution Agent.',TASK_OWNER_REQUIRED:'Select an execution Agent.',CONTROLLER_OWNS_TASKS:'This node still owns tasks. Keep its original identity/directory as an Agent.',CONTROLLER_EXECUTION_DIRECTORY_NOT_EMPTY:'A directory with execution tasks cannot open as a controller-only entry.'});
Object.assign(messages.zh,{automaticPlacement:'自动分配执行 Agent',AGENT_PLACEMENT_UNAVAILABLE:'没有符合任务条件的在线 Agent。请检查任务槽、Worker 运行环境和日志库连通。',TASK_PLACEMENT_INVALID:'请选择自动分配或指定节点。'});
Object.assign(messages.en,{automaticPlacement:'Assign an Agent automatically',AGENT_PLACEMENT_UNAVAILABLE:'No online Agent qualified for this task. Check task capacity, the Worker runtime, and journal access.',TASK_PLACEMENT_INVALID:'Choose automatic assignment or select a node.'});
function globalTasks(){return session?.taskControlScope==='GLOBAL';}
function taskPlacementEnabled(){return globalTasks()||Boolean(session?.ratisTaskCommands);}
function clearTaskPages(){taskTicket++;taskAfter='';taskHistory=[];taskLoading=false;}
function clearTaskFilters(){taskFilters={};selectedDestination='';$('task-filter').reset();}
function filteredTasks(){return Boolean(taskFilters.taskId||taskFilters.ownerNodeId);}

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
async function loadTaskPage(after=taskAfter,filters=taskFilters){
 const ticket=++taskTicket;taskLoading=true;
 const query=new URLSearchParams({limit:'20'});
 if(after)query.set('after',after);
 for(const [name,value] of Object.entries(filters))if(value)query.set(name,value);
 try{
  const page=await api('/tasks'+(globalTasks()?'?'+query:''));
  if(ticket!==taskTicket)return false;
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
 }finally{if(ticket===taskTicket){taskLoading=false;render();}}
}
async function applyTaskFilters(filters){
 if(!globalTasks()||taskLoading)return;
 try{if(await loadTaskPage('',filters)){taskHistory=[];render();}}catch(error){notify(error.message);}
}
async function taskPage(direction){if(taskLoading)return;const before=taskAfter,history=[...taskHistory],after=direction==='first'?'':direction==='previous'?history.at(-1)||'':latest.next;if(after==null)return;
 try{if(await loadTaskPage(after)){taskHistory=direction==='first'?[]:direction==='previous'?history.slice(0,-1):[...history,before];render();}}catch(error){notify(error.message);}
}
let activeView='tasks';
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
let failureDialog=null,failureTicket=0,taskDeleteDialog=null,structureDialog=null;
const $=id=>document.getElementById(id),t=key=>messages[lang][key]||key;
const can=permission=>Boolean(session?.permissions?.includes(permission));
function closeTaskDialogs(){
 window.RivomeshWorkspaceMetrics?.close();taskDeleteDialog?.close();structureDialog?.close();
 closeFailureEvidence();closeCaptureRecovery();closeWorkerDiagnostics();
 window.RivomeshRecovery?.close();window.RivomeshHandoff?.close();window.RivomeshValidation?.close();window.RivomeshEditor?.close();
}
function forgetSession(){$('operations-dialog').close();if(['connections','query-workspace'].includes(activeView))view('tasks');window.RivomeshConnections?.clear();window.RivomeshSqlWorkspace?.clear();closeTaskDialogs();remoteTask=null;clearTaskFilters();window.RivomeshAccounts?.close();window.RivomeshAudit?.close();window.RivomeshWorkspaceAdvice?.close();window.RivomeshWorkspaceWrites?.close();sessionGeneration++;session=null;busy=null;clearTaskPages();clearOwners();clearNodes();clearDraft();$('create-dialog').close();capabilities=[];latest={tasks:[],invalidConfigs:[]};render();renderAdapters();}
const text=(tag,value,cls)=>{const e=document.createElement(tag);e.textContent=value;if(cls)e.className=cls;return e;};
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
   ||document.querySelector('#task-list .task-card.selected')||$('tasks-nav');
  replacement.focus();
 },{once:true});
 dialog.showModal();
}
function openOperationsGuide(section){
 if(!session)return;
 const dialog=$('operations-dialog');
 for(const topic of dialog.querySelectorAll('details'))topic.open=topic.id===section;
 dialog.querySelector('.dialog-content').scrollTop=0;
 showManagedDialog(dialog);
 if(section)$(section).querySelector('summary').focus();
}
$('operations-nav').onclick=()=>openOperationsGuide('operations-tasks');
$('operations-close').onclick=()=>$('operations-dialog').close();
function translateOperationsManuals(){
 const language=lang==='zh'?'zh-CN':'en';
 for(const manual of $('operations-dialog').querySelectorAll('[data-operator-manual]'))
  manual.href='/operations/'+language+'/'+manual.dataset.operatorManual+'.md';
}
function translate(){translateOperationsManuals();if(failureDialog){failureDialog.querySelectorAll('[data-failure-label]').forEach(e=>e.textContent=t(e.dataset.failureLabel));const events=failureDialog.querySelector('.failure-event-list');if(events?._failureEvents)renderFailureEvents(events,events._failureEvents);}document.documentElement.lang=lang==='zh'?'zh-CN':'en';document.querySelectorAll('[data-i18n]').forEach(e=>e.textContent=t(e.dataset.i18n));$('language').textContent=lang==='zh'?'English':'中文';[0,1,2].forEach(i=>$('step-label-'+i).textContent=t('step'+i));render();renderAdapters();renderNodes();$('page-title').textContent=t(activeView);if($('create-dialog').open)wizardMode();window.RivomeshEditor?.translate();window.RivomeshAudit?.translate();window.RivomeshAccounts?.translate();window.RivomeshRecovery?.translate();window.RivomeshNodeSettings?.render();window.RivomeshWorkspaceMetrics?.render();window.RivomeshConnectionQueryWorkspace?.render();window.RivomeshSqlWorkspace?.render();window.RivomeshWorkspaceAdvice?.render();window.RivomeshWorkspaceWrites?.render();}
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
  await loadTaskPage();
  if(generation!==sessionGeneration)return;
  if(!capabilities.length)capabilities=await api('/capabilities');
  if(taskPlacementEnabled()&&can('TASK_CREATE')&&!ownerLoaded)await loadOwners();
  if(generation!==sessionGeneration)return;
  render();renderAdapters();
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
   button.type='button';button.dataset.ratisNodeCommand=action;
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
 receipt.type='button';receipt.dataset.ratisNodeReceipt='';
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
  selected=id;selectedDestination='';report('');view('tasks');render();
  $('task-list').querySelector('.task-card.selected')?.focus({preventScroll:true});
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
function clearNodes(){window.RivomeshNodeSettings?.close();window.RivomeshVoters?.reset();window.RivomeshNodeRecovery?.reset();nodeCommandReceipts.clear();nodeTicket++;nodePage=null;nodeAfter='';nodeLoading=false;$('nodes-list').replaceChildren();$('nodes-state').textContent='';$('nodes-error').textContent='';$('nodes-next').classList.add('hidden');clusterTaskTicket++;clusterTaskOpenTicket++;clusterTaskPage=null;clusterTaskLoading=false;$('cluster-task-error').textContent='';$('cluster-task-lookup').reset();$('cluster-task-lookup-result').textContent='';$('cluster-task-catalog').open=false;renderClusterTasks();}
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
function renderNodes(){
 window.RivomeshVoters?.render();
 window.RivomeshNodeRecovery?.render(nodePage);
 const root=$('nodes-list');root.replaceChildren();$('nodes-reload').disabled=nodeLoading||!can('ACCOUNT_ADMIN');$('nodes-next').disabled=nodeLoading;
 renderClusterTasks();renderExecutionPolicy();
 $('nodes-next').classList.toggle('hidden',!nodePage?.next);if(!nodePage)return;
 document.querySelector('[data-i18n=nodesHelp]').textContent=t(nodePage.ratisTaskCommands?'ratisNodeCommands':globalTasks()?'globalNodesHelp':'nodesHelp');
 const ratis=nodePage.controlBackend==='RATIS',raft=nodePage.raft;
 const members=nodePage.voterConfiguration;
 const state=[t(nodePage.mode==='STANDALONE'?'nodesStandalone':'nodesShared')];
 if(nodePage.clusterId)state.push(nodePage.clusterId);
 if(ratis)state.push('Apache Ratis');
 if(ratis&&Number.isInteger(raft?.voters)&&Number.isInteger(raft?.requiredQuorum)){
  state.push(t('nodesVoters')+' '+raft.voters,t('nodesQuorum')+' '+raft.requiredQuorum);
  if(raft.transport==='MTLS'||raft.transport==='LOOPBACK')state.push(t(raft.transport==='MTLS'?'nodesTransportTls':'nodesTransportLocal'));
  if(Array.isArray(members?.members)&&members.members.length===raft.voters)state.push(members.members.join(', '));
  if(members?.certificatePins===true)state.push(t('nodesCertificatesPinned'));
 }
 state.push(t(ratis?'nodesObservedRatis':'nodesObserved')+': '+nodePage.observedAt);
 $('nodes-state').textContent=state.join(' · ');
 for(const node of nodePage.nodes||[]){
  const card=text('article','','node-card'),heading=text('div','','panel-heading');heading.append(text('strong',node.id),badge(node.state));card.append(heading,text('p',t(node.role==='CONTROLLER'?(ratis?'nodeVoterOnly':'nodeController'):node.role==='AGENT'?'nodeAgent':'nodesRole')+(node.id===nodePage.localNodeId&&(!nodePage.localNodeEpoch||node.epoch===nodePage.localNodeEpoch)?' · '+t('nodesLocal'):''),'subtle'));
  const localHistory=node.id===nodePage.localNodeId&&(!nodePage.localNodeEpoch||node.epoch===nodePage.localNodeEpoch);
  const routedHistory=ratis&&nodePage.ratisNodeMetrics&&node.state==='HEALTHY';
  if((localHistory||routedHistory)&&(!session?.nodeScope||session.nodeScope.includes(node.id))){
   const history=window.RivomeshWorkspaceMetrics?.button('/nodes/'+encodeURIComponent(node.id)+'/metrics',{},node.id,'node');
   if(history)heading.append(history);
  }
  const policy=nodePage.executionPolicy;
  if(policy&&node.executionHold){
   const observed=node.state==='HEALTHY'?' · '+t(node.executionQuiescent?'executionQuiescent':'executionDraining'):'';
   card.append(text('p',t(node.executionHold)+observed,'subtle'));
  }
  if(policy?.nodeActionsAllowed&&node.role!=='CONTROLLER'&&members?.members?.includes(node.id)&&(!session?.nodeScope||session.nodeScope.includes(node.id))){
   const paused=policy.pausedNodes.includes(node.id),action=text('button',t(paused?'resumeNodeTasks':'pauseNodeTasks'),'quiet');
   action.type='button';action.disabled=executionPolicyBusy||nodeLoading;action.dataset.executionNode=node.id;
   action.onclick=()=>changeExecutionPolicy(paused?'RESUME_NODE':'PAUSE_NODE',node.id);heading.append(action);
  }
  if(nodePage.ratisTaskCommands&&node.state==='HEALTHY'){
   const settings=text('button',t('nodeSettingsTitle'),'quiet');
   settings.type='button';settings.dataset.settingsNode=node.id;settings.onclick=()=>window.RivomeshNodeSettings?.open(node.id);
   heading.append(settings);
  }
  const details=document.createElement('dl');for(const [label,value]of [[t('nodesVersion'),node.version],[t('nodesJvm'),node.jvm+' / '+node.architecture+' / '+node.processors],[t('nodesHeap'),window.RivomeshConnectionMetrics?.formatQuantity(Number(node.heapBytes),'bytes')||t('nodesUnknown')],[t('nodesCapacity'),node.taskCapacity+' / '+node.runningCapacity],[t('nodesEpoch'),node.epoch],[t('nodesHeartbeat'),node.lastHeartbeat],[t('nodesExpires'),node.leaseExpiresAt||t('nodesNoLease')],['SHA256',node.artifactSha256||t('nodesUnknown')]]){details.append(text('dt',label),text('dd',value??t('nodesUnknown')));}card.append(details,text('h3',t('nodesTasks')));
  if(!node.tasks?.length)card.append(text('p',t('nodesNoTasks'),'subtle'));
  else{const list=document.createElement('ul');for(const task of node.tasks){const row=text('li',task.id+' · '+t(task.workerState||'UNKNOWN')+' · '+(task.observedAt||t('nodesUnknown')));nodeTaskControls(row,node,task);list.append(row);}card.append(list);}root.append(card);
 }
 if(nodePage.localProblem)$('nodes-error').textContent=explain(nodePage.localProblem);
}
async function loadNodes(after=nodeAfter){
 if(!can('ACCOUNT_ADMIN')||nodeLoading)return;const ticket=++nodeTicket;nodeLoading=true;renderNodes();
 try{const page=await api('/nodes?limit=20'+(after?'&after='+encodeURIComponent(after):''));if(ticket!==nodeTicket)return;nodeAfter=after;nodePage=page;$('nodes-error').textContent='';}
 catch(error){if(ticket!==nodeTicket)return;nodePage=null;$('nodes-state').textContent='';$('nodes-error').textContent=error.message;}
 finally{if(ticket===nodeTicket){nodeLoading=false;renderNodes();}}
}
Object.assign(messages.zh,{MAINTENANCE:'维护锁定',DM_TARGET_MIGRATION_ACTIVE:'达梦迁移正在维护。使用原计划完成切换并核对回执，再启动任务。',CLICKHOUSE_DATA_MAINTENANCE_ACTIVE:'ClickHouse 迁移切点已预留。核对封存文件和原回执，解除维护后再启动。'});
Object.assign(messages.en,{MAINTENANCE:'Maintenance hold',DM_TARGET_MIGRATION_ACTIVE:'A Dameng migration is in progress. Resume it with the original plan and verify the receipt before starting the task.',CLICKHOUSE_DATA_MAINTENANCE_ACTIVE:'The ClickHouse migration cut is reserved. Verify the sealed intent and original receipt, then release the hold before starting.'});
function status(task){if(task.desired==='ARCHIVED')return 'ARCHIVED';if(task.status.run_state==='MAINTENANCE')return 'MAINTENANCE';if(task.workerState!=='RUNNING')return task.workerState;if(task.status.run_state==='RUNNING'&&task.status.subscriptions?.some(s=>s.state==='PAUSED'))return 'PARTIAL_FAILURE';if(task.status.run_state==='RUNNING'&&task.status.subscriptions?.some(s=>s.state==='RUNNING'&&s.errorCode))return 'RETRYING';return task.status.run_state||task.workerState;}
function badge(value){return text('span',t(value),'badge '+(['RUNNING','STREAMING','SNAPSHOT_DONE','SUCCEEDED','AVAILABLE','VERIFIED','HEALTHY'].includes(value)?'good':['PAUSED','CRASH_LOOP','FAILED','ERROR','PARTIAL_FAILURE','STALE'].includes(value)?'bad':['PENDING','MAINTENANCE','BACKOFF','WAITING_SOURCE','RETRYING','PARTIALLY_VERIFIED'].includes(value)?'warn':''));}
function render(){
 window.RivomeshAudit?.render();window.RivomeshAccounts?.render();window.RivomeshConnections?.render();
 mountClusterTaskCatalog();
 const sqlNavigation=$('query-workspace-nav'),nativeWorkspace=session?.sqlWorkspaceAvailable===true;
 sqlNavigation.textContent=t(nativeWorkspace?'query-workspace':'connectionQueryWorkspace');
 sqlNavigation.classList.toggle('hidden',nativeWorkspace?!can('ACCOUNT_ADMIN'):!session?.connectionQueryAvailable||can('ACCOUNT_ADMIN'));
 if(nativeWorkspace)sqlNavigation.removeAttribute('aria-haspopup');
 renderOwners();const global=globalTasks();document.querySelector('[data-i18n=localControl]').textContent=t(session?.ratisTaskCommands?'ratisControl':global?'globalControl':'localControl');document.querySelector('[data-i18n=nodesHelp]').textContent=t(nodePage?.ratisTaskCommands?'ratisNodeCommands':global?'globalNodesHelp':'nodesHelp');
 $('task-filter').classList.toggle('hidden',!global);
 for(const [key,paged]of [['totalTasks',filteredTasks()?'filteredTotal':'globalTotal'],['running','pageRunning'],['attention','pageAttention'],['pendingTransactions','pagePending']])document.querySelector('[data-i18n='+key+']').textContent=t(global?paged:key);
 $('task-pagination').classList.toggle('hidden',!global);$('tasks-first').disabled=taskLoading||!taskHistory.length;$('tasks-previous').disabled=taskLoading||!taskHistory.length;$('tasks-next').disabled=taskLoading||!latest.next;$('task-page-status').textContent=t('taskPage')+': '+latest.tasks.length+' / '+(latest.total??latest.tasks.length);
 $('workspace-writes-nav').textContent=t('workspaceWrites');
 $('workspace-writes-nav').classList.toggle('hidden',!session?.workspaceWritesAvailable||!can('ACCOUNT_ADMIN'));
 $('workspace-advice-nav').textContent=t('workspaceAdvice');
 $('workspace-advice-nav').classList.toggle('hidden',!session?.workspaceAdviceAvailable||!can('ACCOUNT_ADMIN'));
 $('operations-nav').disabled=!session;
 $('nodes-nav').disabled=!can('ACCOUNT_ADMIN');$('new-task').disabled=!can('TASK_CREATE');$('import-task').disabled=!can('TASK_CREATE');$('session-info').textContent=session?session.id+' · '+t('ROLE_'+session.role)+(Array.isArray(session.taskScope)?' · '+t('taskScope')+' '+session.taskScope.length:'')+(Array.isArray(session.nodeScope)?' · '+t('nodeScope')+' '+session.nodeScope.length:''):'';$('session-info').title=[Array.isArray(session?.taskScope)?session.taskScope.join(', '):'',Array.isArray(session?.nodeScope)?t('nodeScope')+': '+session.nodeScope.join(', '):''].filter(Boolean).join(' | ');
 $('total-count').textContent=global?(latest.total??latest.tasks.length):latest.tasks.length;$('running-count').textContent=latest.tasks.filter(x=>x.workerState==='RUNNING').length;$('attention-count').textContent=latest.tasks.filter(x=>['PAUSED','CRASH_LOOP','RETRYING','WAITING_SOURCE','ERROR','PARTIAL_FAILURE'].includes(status(x))||(x.problem&&x.problem!=='NOT_INITIALIZED')).length;$('pending-count').textContent=latest.tasks.reduce((n,x)=>n+(Number(x.status.pending_transactions)||0),0).toLocaleString();
 const list=$('task-list');
 const focusedCard=list.contains(document.activeElement)?document.activeElement.dataset.taskId:null;
 list.replaceChildren();if(!latest.tasks.length){const empty=text('div','','empty');empty.append(text('span','⇄','empty-icon'),text('h2',t(filteredTasks()?'noTaskMatch':(Array.isArray(session?.taskScope)||Array.isArray(session?.nodeScope))?'noGrantedTasks':'emptyTitle')),text('p',t(filteredTasks()?'noTaskMatchHelp':(Array.isArray(session?.taskScope)||Array.isArray(session?.nodeScope))?'noGrantedTasksHelp':'emptyHelp')));const button=text('button',t('newTask'),'primary');button.disabled=!can('TASK_CREATE');button.onclick=openCreate;empty.append(button);list.append(empty);}
 if(!latest.tasks.some(x=>x.id===selected)){selected=latest.tasks[0]?.id||'';selectedDestination='';}
 latest.tasks.forEach(task=>{const card=text('button','','task-card'+(task.id===selected?' selected':'')),title=text('div','','card-title');card.dataset.taskId=task.id;title.append(text('span',task.id),badge(status(task)));card.append(title,text('div',task.sourceDatabase+' → '+(task.targetCount?t('targetInstances')+' '+task.targetCount:task.targetSchema),'route'));const state=[];
 if(task.desired&&task.desired!==status(task))state.push(t('desiredTaskState')+' · '+t(task.desired));
 if(task.statusAvailable===false&&task.observedAt)state.push(t('staleTaskObservation'));
 if(task.ownerNodeId)state.push(t('ownerNode')+' · '+task.ownerNodeId);
 if(state.length)card.append(text('div',state.join(' / '),'subtle'));
 card.onclick=()=>{
  clusterTaskOpenTicket++;$('cluster-task-lookup-result').textContent='';
  if(selected!==task.id)selectedDestination='';
  if(remoteTask&&remoteTask.id!==task.id){
   latest={...latest,tasks:latest.tasks.filter(row=>row.id!==remoteTask.id||!row.ratisRemote)};
   remoteTask=null;
  }
  selected=task.id;render();
 };
 list.append(card);if(focusedCard===task.id)card.focus({preventScroll:true});});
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
 schemaDriftTitle:'MySQL 结构差异',postgresSchemaDriftTitle:'PostgreSQL 结构差异',oracleSchemaDriftTitle:'Oracle PDB 结构差异',schemaDriftScope:'当前源目录与日志中记录的结构对比。当前目录可能包含后续 DDL。',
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
 schemaDriftTitle:'MySQL schema differences',postgresSchemaDriftTitle:'PostgreSQL schema differences',oracleSchemaDriftTitle:'Oracle PDB schema differences',schemaDriftScope:'The current source catalog is compared with recorded journal schemas. It can include later DDL.',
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
  CURRENT_ORACLE_PDB_CATALOG_VS_JOURNAL:'oracleSchemaDriftTitle'};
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
 if(!(truncate||oracle||report.mysqlDdlReviewAvailable)||!can('TASK_CONFIG')||task.operations.some(op=>op.status==='PENDING')
    ||!Number.isSafeInteger(report.errorGeneration)||!task.revision)return;
 const section=text('section','','callout'),review=text('button',t(truncate?'postgresTruncateReview':oracle?'oracleColumnReview':'mysqlDdlReview'),'quiet'),details=text('div');
 const endpoint='/tasks/'+encodeURIComponent(task.id)+(truncate?'/postgres-truncate/':oracle?'/oracle-column/':'/mysql-ddl/');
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
   }else{
    for(const [id,target] of Object.entries(plan.destinations)){
     const projection=target.index?' · '+t(target.index.unique?'mysqlDdlUnique':'mysqlDdlOrdinary')+' '+target.index.targetName+(target.renamedIndex?' → '+target.renamedIndex.targetName:''):'';
     destinations.append(text('li',id+' · '+target.relation+projection));
    }
   }
   const change=truncate?'TRUNCATE':oracle?plan.column+' '+oracleColumnType(plan):plan.index?t(plan.index.renameTo?'mysqlDdlIndexRename':plan.index.drop?'mysqlDdlIndexDrop':'mysqlDdlIndexAdd')+' · '
    +t(plan.index.sourceUnique?'mysqlDdlUnique':'mysqlDdlOrdinary')+' '+plan.index.name
    +(plan.index.renameTo?' → '+plan.index.renameTo:'')+' ('+plan.index.columns.join(', ')+')'
    :plan.column+' '+plan.mysqlType;
   const agree=document.createElement('input'),label=text('label');
   const apply=text('button',t(truncate?'postgresTruncateApprove':oracle?'oracleColumnApply':'mysqlDdlApply'),'primary');
   agree.type='checkbox';
   label.append(agree,document.createTextNode(t(truncate?'postgresTruncateConfirm':oracle?'oracleColumnConfirm':'mysqlDdlConfirm')));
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
    :(oracle?plan.owner:plan.database)+'.'+plan.table+' · '+change;
   const position=truncate?'LSN '+plan.event.transactionFinalLsn
    :oracle?'SCN '+plan.eventScn+' · '+t('oracleClosedScn')+' '+plan.closedScn:plan.sourceGtid;
   details.replaceChildren(text('p',title),text('p',position),destinations,text('code',sha256),label,apply);
   if(commitInProgress)details.prepend(text('p',t('mysqlDdlPending'),'warning'));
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
  showSourceSchemaDrift(content,report.schemaDrift);
  showMysqlQueryEvent(content,report.blockedMysqlQueryEvent);
  showOracleArchiveEvent(content,report.blockedArchiveEvent,report.blockedArchiveOperation);
  showPostgresRelationEvent(content,report.blockedRelationEvent,report.blockedRelationCatalog);
  showPostgresTruncateEvent(content,report.blockedTruncateEvent,report.blockedTruncateCatalog);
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
 workerDiagnostics:'诊断记录',diagnosticsCapture:'任务与采集',diagnosticsScope:'查看范围',
 diagnosticsTimeline:'任务时间线',diagnosticsSubmitted:'已提交',
 diagnosticsTaskCreated:'任务已创建',diagnosticsExitCode:'退出码',
 diagnostic_WORKER_EXITED:'执行进程异常退出',diagnostic_WORKER_START_FAILED:'执行进程启动失败',
 diagnostic_WORKER_RESTARTING:'已自动重启执行进程',
 diagnosticsPhaseFilter:'采集故障阶段',diagnosticsEventFilter:'目标事件',diagnosticsAll:'全部',
 diagnosticsSince:'起始时间',diagnosticsObservedAt:'日志读取时间',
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
 workerDiagnostics:'Diagnostics',diagnosticsCapture:'Task and capture',diagnosticsScope:'View events for',
 diagnosticsTimeline:'Task timeline',diagnosticsSubmitted:'Submitted',
 diagnosticsTaskCreated:'Pipeline created',diagnosticsExitCode:'Exit code',
 diagnostic_WORKER_EXITED:'Worker exited with an error',diagnostic_WORKER_START_FAILED:'Worker could not start',
 diagnostic_WORKER_RESTARTING:'Worker restarted automatically',
 diagnosticsPhaseFilter:'Capture failure phase',diagnosticsEventFilter:'Target event',diagnosticsAll:'All',
 diagnosticsSince:'Starting at',diagnosticsObservedAt:'Log read time',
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
  if(!['CHECK','START','RESUME','STOP','PAUSE'].includes(op.action))continue;
  const action=t(op.action.toLowerCase()),at=op.finishedAt||op.createdAt;
  if(op.createdAt&&(op.finishedAt||op.status==='PENDING'))
   entries.push({at:op.createdAt,label:action+' · '+t('diagnosticsSubmitted'),actor:op.actorId});
  if(at&&op.status!=='PENDING')entries.push({at,label:action+' · '+t(op.status)+(op.code?' · '+explain(op.code):''),actor:op.actorId});
 }
 return entries;
}

function diagnosticTimeline(events,pipeline,since,nextCursor,owner){
 const entries=events.map(item=>{
  let label=t('diagnostic_'+item.event)+(item.phase?' · '+t('fault_'+item.phase):'');
  if(item.code==='SOURCE_AUTHENTICATION_FAILED')label+=' · '+t('sourceLoginRejectedTitle');
  if(item.exitCode!==undefined)label+=' · '+t('diagnosticsExitCode')+' '+item.exitCode;
  return {at:item.at,label,owner};
 });
 if(pipeline){
  const lowerBound=nextCursor&&events.length?Date.parse(events.at(-1).at):-Infinity;
  for(const entry of diagnosticOperationEntries(pipeline)){
   if(Date.parse(entry.at)>=Math.max(lowerBound,since))entries.push(entry);
  }
 }
 return entries.sort((left,right)=>Date.parse(right.at)-Date.parse(left.at));
}

let workerDiagnosticsDialog;
function closeWorkerDiagnostics(){
 if(!workerDiagnosticsDialog)return;
 const dialog=workerDiagnosticsDialog;workerDiagnosticsDialog=null;
 dialog.close();dialog.remove();
}
function openWorkerDiagnostics(task){
 closeWorkerDiagnostics();
 const dialog=text('dialog','','failure-review-dialog worker-diagnostics'),content=text('section'),close=text('button',t('closeFailureEvidence'));
 const scope=text('select'),source=text('option',t('diagnosticsCapture'));
 let requestSequence=0,loadedEvents=[];
 source.value='';scope.append(source);
 for(const destination of task.destinations||[]){
  const option=text('option',destination.id);option.value=destination.id;scope.append(option);
 }
 workerDiagnosticsDialog=dialog;
 dialog.setAttribute('aria-label',t('workerDiagnostics'));
 close.onclick=closeWorkerDiagnostics;
 dialog.addEventListener('cancel',event=>{event.preventDefault();closeWorkerDiagnostics();});
 const filters=text('div','','form-grid');
 if(scope.options.length>1){
  const label=text('label');label.append(text('span',t('diagnosticsScope')),scope);filters.append(label);
 }
 const category=text('select'),categoryCaption=text('span'),categoryLabel=text('label'),
  since=text('input'),sinceLabel=text('label');
 category.dataset.diagnosticCategory='';since.dataset.diagnosticSince='';since.type='datetime-local';
 categoryLabel.append(categoryCaption,category);
 sinceLabel.append(text('span',t('diagnosticsSince')),since);
 filters.append(categoryLabel,sinceLabel);
 function updateCategories(){
  const target=Boolean(scope.value);
  categoryCaption.textContent=t(target?'diagnosticsEventFilter':'diagnosticsPhaseFilter');
  const all=text('option',t('diagnosticsAll'));all.value='';category.replaceChildren(all);
  const categories=target?['TARGET_PAUSED','TARGET_RETRYING','TARGET_RETRY_CLEARED']:pipelineFaultStages;
  for(const value of categories){
   const option=text('option',t((target?'diagnostic_':'fault_')+value));
   option.value=value;category.append(option);
  }
 }
 scope.onchange=()=>{updateCategories();load();};
 category.onchange=()=>load();since.onchange=()=>load();
 updateCategories();
 layoutDialog(dialog,text('h2',t('workerDiagnostics')),close,[filters,content]);
 document.body.append(dialog);showManagedDialog(dialog);
 async function load(cursor=''){
  const sequence=++requestSequence,target=scope.value,categoryValue=category.value,sinceValue=since.value;
  const merged=!target&&!categoryValue;
  const pipeline=merged?(latest?.tasks.find(item=>item.id===task.id)||task):null;
  const earliest=sinceValue?Date.parse(sinceValue):-Infinity;
  if(!cursor)loadedEvents=[];
  content.replaceChildren(text('p',t('pending')));
  function draw(events,nextCursor,observedAt,owner,error){
   const entries=diagnosticTimeline(events,pipeline,earliest,nextCursor,owner);
   const list=text('ol');
   for(const item of entries){
    const date=text('time',new Date(item.at).toLocaleString());
    date.dateTime=item.at;
    const label=item.label+(item.actor?' · '+item.actor:'')+(item.owner?' · '+item.owner:'');
    const row=text('li');row.append(date,document.createTextNode(' · '+label));list.append(row);
   }
   content.replaceChildren();
   if(merged)content.append(text('h3',t('diagnosticsTimeline')));
   if(owner)content.append(text('p',t('ownerNode')+' · '+owner,'subtle'));
   if(observedAt)content.append(text('p',t('diagnosticsObservedAt')+' · '+new Date(observedAt).toLocaleString(),'subtle'));
   if(error)content.append(text('p',error.message,'callout warning'));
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
 editSourceCredentials:'更新源库凭据'
});
Object.assign(messages.en,{
 sourceLoginRejectedTitle:'Source sign-in rejected',
 sourceLoginRejected:'The source rejected sign-in. Check the account and password. After saving new credentials, check connectivity before starting the task.',
 sourceConnectHelp:'Check the address, account, password and network access from the executor.',
 editSourceCredentials:'Update source credentials'
});
function renderPipelineFault(root,task){
 if(task.formatVersion!==1)return false;
 const status=task.status||{};
 const stage=task.workerErrorStage||status.error_stage||status.worker_error_stage;
 if(!pipelineFaultStages.has(stage))return false;
 const code=task.workerErrorCode||status.error_code||status.worker_error_code;
 const rejected=stage==='SOURCE_CONNECT'&&code==='SOURCE_AUTHENTICATION_FAILED';
 const help=rejected?'sourceLoginRejected'
  :stage==='SOURCE_CONNECT'&&task.sourceType&&task.sourceType!=='MYSQL'?'sourceConnectHelp':'faultHelp_'+stage;
 const card=text('section','','callout warning pipeline-failure');
 card.append(text('strong',t('fault_'+stage)),text('p',t(help)));
 if(code)card.append(text('span',explain(code),'subtle'));
 if(can('TASK_CONFIG')){
  if(status.run_state==='ERROR'&&(stage.startsWith('SOURCE_')||['DDL','NORMALIZE'].includes(stage))){
   const review=text('button',t('reviewSource'),'quiet');
   review.onclick=()=>openCaptureRecovery(task);card.append(review);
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
   :target.consistency==='VERSIONED_MATERIALIZATION'?'flowMaterializedReceipt':'flowSqlReceipt';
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
 const rows=[
  ['desiredTaskState',task.desired],['phase',status.phase],['sharedState',status.run_state],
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
 structureInstalled:'数据库实际结构',structureConfigured:'任务配置范围',structureRefresh:'刷新结构',structureNext:'下一页',
 structureColumns:'列',structurePrimary:'主键',structureForeign:'外键',structureConstraints:'其他约束',structureIndexes:'索引',structureObserved:'读取时间',
 structureName:'名称',structureType:'类型',structureNullable:'允许空值',structureGenerated:'生成列',structurePosition:'顺序',
 structureSize:'长度或精度',structureScale:'小数位',structureColumn:'列名',structureReferencedCatalog:'引用库',structureReferencedSchema:'引用 Schema',
 structureReferencedTable:'引用表',structureReferencedColumn:'引用列',structureUnique:'唯一',structureDirection:'方向',
 structureUnavailable:'当前目标协议未提供数据库结构。',structureEmpty:'当前范围没有可见对象。',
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
 structureInstalled:'Live database structure',structureConfigured:'Configured task scope',structureRefresh:'Refresh structure',structureNext:'Next page',
 structureColumns:'Columns',structurePrimary:'Primary key',structureForeign:'Foreign keys',structureConstraints:'Other constraints',structureIndexes:'Indexes',structureObserved:'Read at',
 structureName:'Name',structureType:'Type',structureNullable:'Nullable',structureGenerated:'Generated',structurePosition:'Position',
 structureSize:'Size or precision',structureScale:'Scale',structureColumn:'Column',structureReferencedCatalog:'Referenced database',structureReferencedSchema:'Referenced schema',
 structureReferencedTable:'Referenced table',structureReferencedColumn:'Referenced column',structureUnique:'Unique',structureDirection:'Direction',
 structureUnavailable:'This destination protocol does not expose database structure.',structureEmpty:'No visible objects in this scope.',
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
 section.append(text('h3',t(title)));
 if(!rows.length){section.append(text('p',t('structureEmpty'),'subtle'));return;}
 const table=text('table'),head=text('thead'),heading=text('tr'),body=text('tbody');
 for(const field of fields){
  const header=text('th',t('structure'+field[0].toUpperCase()+field.slice(1)));
  header.scope='col';heading.append(header);
 }
 for(const row of rows){
  const item=text('tr');
  for(const field of fields)item.append(text('td',row[field]==null?'—':String(row[field])));
  body.append(item);
 }
 head.append(heading);table.append(head,body);
 const wrapper=text('div','','structure-table');wrapper.append(table);section.append(wrapper);
}
function openDatabaseStructure(task){
 structureDialog?.close();
 const dialog=text('dialog','','structure-browser'),title=text('h2',t('structureBrowser'));
 const close=text('button',t('close'),'quiet'),entry=text('select'),namespace=text('select');
 const entryLabel=text('label'),namespaceLabel=text('label'),controls=text('div','','structure-controls');
 const section=text('section'),observed=text('p','','subtle'),message=text('p'),actions=text('div');
 const refresh=text('button',t('structureRefresh'),'quiet'),next=text('button',t('structureNext'),'quiet');
 const list=text('div','','structure-objects');
 let choices=[],sequence=0,cursor=null,table=null,after=null;
 title.id='database-structure-heading';dialog.setAttribute('aria-labelledby',title.id);
 observed.setAttribute('aria-live','polite');message.setAttribute('role','status');
 entryLabel.append(text('span',t('structureEntry')),entry);namespaceLabel.append(text('span',t('structureNamespace')),namespace);
 controls.append(entryLabel,namespaceLabel);
 actions.append(refresh,next);
 layoutDialog(dialog,title,close,[text('h3',t('structureConfigured')),controls,observed,message,list,section],actions);
 close.onclick=()=>dialog.close();
 dialog.addEventListener('close',()=>{dialog.remove();if(structureDialog===dialog)structureDialog=null;},{once:true});
 refresh.disabled=next.disabled=true;
 const option=(name,value)=>{const item=text('option',name);item.value=value;return item;};
 function showDetails(found){
  section.replaceChildren(text('h3',t('structureInstalled')+' · '+found.name),text('p',found.type,'subtle'));
  renderStructureTable(section,'structureColumns',found.columns,['name','type','nullable','size','scale','generated','position']);
  for(const [kind,title,fields] of [
   ['primaryKeys','structurePrimary',['name','column','position']],
   ['foreignKeys','structureForeign',['name','column','position','referencedCatalog','referencedSchema','referencedTable','referencedColumn']],
   ['constraints','structureConstraints',['name','type']],
   ['indexes','structureIndexes',['name','column','type','position','unique','direction']]
  ])if(!found.unavailable.includes(kind))renderStructureTable(section,title,found[kind]||[],fields);
  if(found.unavailable.length)section.append(text('p',t('structurePartial'),'subtle'));
 }
 async function load(selection,draw){
  const ticket=++sequence;refresh.disabled=true;next.disabled=true;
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
   next.disabled=!cursor;
  }}
 }
 function selection(){return {target:choices[Number(entry.value)]?.id,namespace:namespace.value};}
 function page(offset){
  table=null;after=offset;cursor=null;section.replaceChildren();list.replaceChildren();
  if(!choices[Number(entry.value)]?.available){message.textContent=t('structureUnavailable');next.disabled=refresh.disabled=true;return;}
  if(!namespace.value){message.textContent=t('structureEmpty');next.disabled=refresh.disabled=true;return;}
  load({...selection(),after:offset},result=>{
   cursor=result.next||null;
   for(const name of result.tables){
    const button=text('button',name,'quiet');button.type='button';
    button.onclick=()=>{table=name;section.replaceChildren();load({...selection(),table:name},detail=>showDetails(detail.table));};
    list.append(button);
   }
   if(!result.tables.length)message.textContent=t('structureEmpty');
  });
 }
 function setNamespaces(){
  observed.textContent='';
  const scopes=choices[Number(entry.value)]?.namespaces||[];
  namespace.replaceChildren(...scopes.map(name=>option(name,name)));page(null);
 }
 entry.onchange=setNamespaces;
 namespace.onchange=()=>{observed.textContent='';page(null);};
 refresh.onclick=()=>table===null?page(after):load({...selection(),table},result=>showDetails(result.table));
 next.onclick=()=>{if(cursor)page(cursor);};
 document.body.append(dialog);structureDialog=dialog;showManagedDialog(dialog);
 load({},result=>{
  choices=[result.configuration.source,...result.configuration.targets];
  entry.replaceChildren(...choices.map((choice,index)=>option((choice.id||t('structureSource'))+' · '+choice.product,String(index))));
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
function renderDetail(task){const root=$('task-detail');root.replaceChildren();if(!task){root.append(text('div',t('selectTask'),'empty'));return;}const body=text('div','','detail-body'),title=text('div','','detail-title'),heading=text('div');heading.append(text('span',(task.sourceType||'MYSQL')+' → '+(task.targetType||'GAUSS'),'eyebrow'),text('h3',task.id),text('p',task.sourceCluster,'subtle'));if(task.createdBy)heading.append(text('p',t('createdBy')+': '+task.createdBy+' ('+t('ROLE_'+task.createdRole)+')','subtle'));title.append(heading,badge(status(task)));body.append(title);const actions=text('div','','detail-actions'),pending=task.operations.some(x=>x.status==='PENDING');
 const archived=task.desired==='ARCHIVED';
 const journalState=task.status.run_state;
 const maintenance=journalState==='MAINTENANCE';
 const clusterTask=globalTasks()||task.ratisRemote||session?.ratisTaskCommands;
 const requiresResume=['PAUSED','ERROR'].includes(journalState);
 const running=task.desired==='RUNNING'&&task.workerState==='RUNNING';
 const stopped=task.desired==='STOPPED'&&task.workerState==='STOPPED';
 const primary=requiresResume?'RESUME':running?'PAUSE':'START';
 const blocked={START:maintenance||running||requiresResume,STOP:stopped,
  PAUSE:maintenance||task.desired==='PAUSED'||journalState==='PAUSED',
  RESUME:task.statusAvailable===false||!requiresResume};
 if(archived&&task.archivedAt)body.append(text('p',t('archivedAt')+' · '+new Date(task.archivedAt).toLocaleString()+'  '+t('archivedBy')+' · '+task.archivedBy,'subtle'));
 renderTaskArchival(actions,task,pending);
 const metricsHistory=taskMetricsButton(task);if(metricsHistory)actions.append(metricsHistory);
 if(task.formatVersion===1&&task.revision&&can('TASK_CONFIG')&&(!globalTasks()||session?.ratisTaskCommands)){
  const structure=text('button',t('structureBrowser'),'quiet');
  structure.dataset.databaseStructure='';structure.onclick=()=>openDatabaseStructure(task);actions.append(structure);
 }
 if(!archived)for(const action of ['CHECK','START','STOP','PAUSE','RESUME']){
  const label=action==='STOP'&&clusterTask?'globalStop':action==='PAUSE'&&!clusterTask?'localPause':action.toLowerCase();
  const button=text('button',t(label),action===primary?'primary':'');
  button.dataset.taskAction=action;
  button.disabled=!can('TASK_CONTROL')||pending||Boolean(blocked[action]);
  button.onclick=()=>command(task,action);actions.append(button);
 }
 const configure=text('button',t('configuration'),'quiet');
 configure.disabled=!can('TASK_CONFIG')||!window.RivomeshEditor;
 configure.onclick=()=>window.RivomeshEditor.open(task);
 actions.append(configure);
 if(!configure.disabled&&task.revision){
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
 const scope=task.ratisRemote||session?.ratisTaskCommands?'ratisTaskScope':globalTasks()?'globalScope':'scope';
 body.append(actions,text('div',t(scope),'callout'));
 if(task.ownerNodeId)body.append(text('p',t('ownerNode')+': '+task.ownerNodeId+' · '+t(task.ownerState||'UNKNOWN'),'callout'));
 if(task.ownerObservedAt)body.append(text('p',t('ownerObserved')+': '+new Date(task.ownerObservedAt).toLocaleString(),'subtle'));
 if(task.configurationPending)body.append(text('p',t('configurationPending'),'callout warning'));
 if(task.configurationProjectionPending)body.append(text('p',t('CONFIG_PROJECTION_PENDING'),'callout warning'));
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
 const faultShown=!archived&&renderPipelineFault(body,task);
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
 root.append(body);
}

Object.assign(messages.zh,{checkDetailsNode:'核查节点'});
Object.assign(messages.en,{checkDetailsNode:'Checking node'});
function formatStorage(bytes){
 return window.RivomeshConnectionMetrics?.formatQuantity(bytes,'bytes')||bytes+' B';
}
function renderTaskHistory(body,task,pending){
 const history=text('div','','history');
 for(const op of task.operations.slice(-8).reverse()){
  const row=text('div');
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
async function command(task,action,subscription){try{await api('/tasks/'+encodeURIComponent(task.id)+'/actions',{method:'POST',headers:{'Content-Type':'application/json','X-Request-ID':requestId()},body:JSON.stringify({action,expectedRevision:task.revision,errorCount:subscription?subscription.errorGeneration:(task.status.error_count??-1),...(subscription?{subscriptionId:subscription.id}:{}),...(task.ratisRemote&&task.ownerNodeId?{expectedOwnerNodeId:task.ownerNodeId}:{})})});notify(t('accepted'));await refresh();}catch(e){notify(e.message);await refresh();}}
Object.assign(messages.zh,{adapterRecoverySkip:'跳过事务',adapterRecoveryCompensation:'前镜像补偿',adapterRecoveryRebuild:'重建',adapterRecovery_REVIEWED_LOCAL_TRANSACTION:'需审阅的本地事务',adapterRecovery_REVIEWED_BEFORE_IMAGES:'使用已审阅的前镜像',adapterRecovery_MANUAL_NEW_BASELINE:'人工规划新基线',adapterRecovery_UNAVAILABLE:'不可用'});
Object.assign(messages.en,{adapterRecoverySkip:'Skip transaction',adapterRecoveryCompensation:'Compensation',adapterRecoveryRebuild:'Rebuild',adapterRecovery_REVIEWED_LOCAL_TRANSACTION:'Reviewed local transaction',adapterRecovery_REVIEWED_BEFORE_IMAGES:'Reviewed before-images',adapterRecovery_MANUAL_NEW_BASELINE:'Plan a new baseline manually',adapterRecovery_UNAVAILABLE:'Unavailable'});
Object.assign(messages.zh,{
 gaussDistributedPending:'GaussDB（写入待验证）',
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
 gaussDistributedPending:'GaussDB (write qualification pending)',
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
const analyticalAdapters=new Set(['CLICKHOUSE','DORIS','HIVE','GBASE_8A']);
const messagingAdapters=new Set(['ACTIVEMQ_ARTEMIS','ACTIVEMQ_CLASSIC','KAFKA','NATS_JETSTREAM','PULSAR','RABBITMQ',
 'RABBITMQ_QUEUE','RABBITMQ_STREAM','REDIS_STREAMS','ROCKETMQ']);
let adapterCategory='ALL';
function adapterCategoryOf(id){
 if(analyticalAdapters.has(id))return 'ANALYTICAL';
 if(messagingAdapters.has(id))return 'MESSAGING';
 return 'RELATIONAL';
}
function roadmapMark(candidate,name){
 const classes=['connection-mark'];
 if(candidate.wide)classes.push('connection-mark-wide');
 if(candidate.onDark)classes.push('adapter-mark-dark');
 const link=text('a','',classes.join(' '));
 link.href=candidate.website;link.target='_blank';link.rel='noopener noreferrer';
 link.setAttribute('aria-label',t('connectionOpenSite')+' · '+name);
 if(candidate.icon){
  const logo=text('img','');
  logo.src='/brand/connections/'+candidate.icon;logo.alt='';logo.loading='lazy';
  link.append(logo);
 }else{
  const label=text('span',name,'adapter-format-mark');
  label.setAttribute('aria-hidden','true');
  link.append(label);
 }
 return link;
}
$('adapter-category-filter').addEventListener('click',event=>{
 const filter=event.target.closest('button[data-adapter-filter]');
 if(!filter||filter.dataset.adapterFilter===adapterCategory)return;
 adapterCategory=filter.dataset.adapterFilter;
 for(const button of $('adapter-category-filter').querySelectorAll('button'))
  button.setAttribute('aria-pressed',String(button===filter));
 renderAdapters();
});
Object.assign(messages.zh,{
 adapterCategory:'产品分类',adapterCategory_ALL:'全部',adapterCategory_RELATIONAL:'关系数据库',
 adapterCategory_ANALYTICAL:'分析数据库',adapterCategory_NOSQL:'NoSQL 数据库',adapterCategory_MESSAGING:'消息系统',
 adapterCategory_SEARCH:'搜索与索引',adapterCategory_LAKEHOUSE:'湖仓与文件',
 adapterCount:'产品数',adapterCategoryEmpty:'这个分类暂时没有连接器。',adapterRoadmapGuide:'连接器评估说明'
});
Object.assign(messages.en,{
 adapterCategory:'Product category',adapterCategory_ALL:'All',adapterCategory_RELATIONAL:'Relational databases',
 adapterCategory_ANALYTICAL:'Analytics databases',adapterCategory_NOSQL:'NoSQL databases',adapterCategory_MESSAGING:'Messaging',
 adapterCategory_SEARCH:'Search and indexing',adapterCategory_LAKEHOUSE:'Lakehouse and files',
 adapterCount:'Products',adapterCategoryEmpty:'There are no connectors in this category yet.',adapterRoadmapGuide:'Connector evaluation notes'
});
function renderAdapters(){
 const root=$('adapter-list');root.replaceChildren();
 const products=new Map();
 for(const adapter of capabilities){
  if(!products.has(adapter.id))products.set(adapter.id,[]);
  products.get(adapter.id).push(adapter);
 }
 const candidates=new Map((window.RivomeshAdapterRoadmap||[]).map(candidate=>[candidate.id,candidate]));
 for(const [id,candidate] of candidates){
  if(products.has(id))continue;
  products.set(id,['SOURCE','SINK'].map((role,index)=>({
   role,status:'PLANNED',note:candidate.en[index],noteZh:candidate.zh[index]
  })));
 }
 $('adapter-roadmap-guide').href='/operations/'+(lang==='zh'?'zh-CN':'en')+'/connector-roadmap.md';
 $('adapter-redis-trademark').classList.toggle('hidden',
  !products.has('REDIS_STREAMS')||!['ALL','MESSAGING'].includes(adapterCategory));
 for(const [id,roles] of products){
  const candidate=candidates.get(id),category=candidate?.category||adapterCategoryOf(id);
  if(adapterCategory!=='ALL'&&adapterCategory!==category)continue;
  const box=text('article','',roles.every(role=>role.status==='PLANNED')?'planned':'');
  box.dataset.adapterProduct=id;box.dataset.adapterCategory=category;
  if(candidate)box.dataset.adapterRoadmap='';
  const branded=['REDIS_STREAMS','OPENGAUSS','GAUSSDB'].includes(id);
  const name=(lang==='zh'?candidate?.nameZh:null)||candidate?.name||
   (branded?window.RivomeshConnections?.productLabel(id)||id:id);
  const mark=candidate?roadmapMark(candidate,name):window.RivomeshConnections?.brandMark(id);
  const heading=text('div','','adapter-card-heading'),identity=text('div','');
  identity.append(text('strong',name),text('span',t('adapterCategory_'+category),'adapter-category-label'));
  if(mark)heading.append(mark);
  heading.append(identity);
  box.append(heading);
  for(const adapter of roles){
   const section=text('section','','adapter-role');
   const note=(lang==='zh'?adapter.noteZh:null)||adapter.note;
   section.append(badge(adapter.status),text('p',t(adapter.role)+(note?' · '+note:'')));
   if(adapter.verificationScope)section.append(text('p',t('adapterVerification_'+adapter.verificationScope),'subtle'));
   if(adapter.role==='SINK'){
    const recovery=[['transactionSkip','adapterRecoverySkip'],['transactionCompensation','adapterRecoveryCompensation'],['rebuildMode','adapterRecoveryRebuild'],
     ['failureReceiptReview','adapterRecoveryReceipt'],['gapNotification','adapterRecoveryNotice']]
     .filter(([field])=>adapter[field]!=null)
     .map(([field,label])=>t(label)+' · '+t('adapterRecovery_'+adapter[field]));
    if(recovery.length)section.append(text('p',recovery.join(' / '),'subtle'));
   }
   box.append(section);
  }
  root.append(box);
 }
 const visible=root.childElementCount;
 $('adapter-count').textContent=t('adapterCount')+' · '+visible;
 if(!visible)root.append(text('p',t('adapterCategoryEmpty'),'subtle'));
 window.RivomeshConnectionReadiness?.render();
}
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

function openCreate(){if(!can('TASK_CREATE'))return;step=0;$('create-form').reset();$('create-owner').value=$('task-owner').value;$('create-auto-placement').checked=$('task-auto-placement').checked;renderOwners();$('extra-targets').replaceChildren();$('first-extra-mappings').replaceChildren();$('primary-messaging').replaceChildren();extraTargetCounter=1;delete $('create-form').elements.targetType.dataset.configuredProduct;$('primary-target-change').hidden=true;$('wizard-runtime-settings').open=false;$('wizard-plan-json').open=false;window.RivomeshConnections?.beginWizard();clearWizardErrors();const id=crypto.getRandomValues(new Uint32Array(1))[0]||910001;$('create-form').elements.serverId.value=id;wizardMode();showStep();showManagedDialog($('create-dialog'));}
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
 if(type==='POSTGRESQL'){
  Object.assign(source,{type,database:f.pgDatabase.value.trim(),topology:'SINGLE',
   postgresql:{publication:f.pgPublication.value.trim(),slotPrefix:f.pgSlotPrefix.value.trim(),failoverSlot:f.pgFailoverSlot.checked}});
  if(f.pgSecondaryIndexes.checked)source.postgresql.captureSecondaryIndexes=true;
  if(f.pgStartLsn.value.trim())Object.assign(source.postgresql,{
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
 }else if(type==='RABBITMQ_QUEUE'){
  Object.assign(source,{type,rabbitQueue:{queue:f.rabbitQueueSourceQueue.value.trim()}});
 }else if(type==='RABBITMQ_STREAM'){
  const limit=f.rabbitStreamSourceMaxKiB.value;
  Object.assign(source,{type,rabbitStream:{stream:f.rabbitStreamSourceStream.value.trim(),
   consumer:f.rabbitStreamSourceConsumer.value.trim(),...(limit?{maxMessageBytes:Number(limit)*1024}:{})}});
 }else if(type==='ROCKETMQ'){
  Object.assign(source,{type,rocketmq:{topic:f.rocketSourceTopic.value.trim(),groupId:f.rocketSourceGroup.value.trim(),start:f.rocketSourceStart.value}});
 }else if(type==='ACTIVEMQ_ARTEMIS'||type==='ACTIVEMQ_CLASSIC'){
  const profile=messageSourceCatalog[type][0],queue=f[profile+'SourceQueue'].value.trim();
  const limit=f[profile+'SourceMaxKiB'].value;
  Object.assign(source,{type,[profile]:{queue,...(limit?{maxMessageBytes:Number(limit)*1024}:{})}});
 }else{
  Object.assign(source,{type,serverId:Number(f.serverId.value)});
 }
 if(version)source.expectedVersion=version;
 return source;
}
Object.assign(messages.zh,{
 messageQueue:'队列名称',rabbitSourceConsumer:'任务专用消费者名称',
 brokerSourceLimit:'每条消息大小上限（KiB）',
 artemisSourceRequirements:'选择已保存的 Artemis 连接与持久独占队列。仅消费字节消息，写入同步日志后提交接收确认。',
 classicSourceRequirements:'选择已保存的 Classic 连接与专用持久队列。仅消费字节消息，写入同步日志后提交接收确认。',
 rabbitQueueSourceRequirements:'选择保存的 RabbitMQ 连接和专用 Quorum 队列。发布者必须为每条持久消息设置唯一消息 ID。',
 rabbitStreamSourceRequirements:'选择保存的 RabbitMQ Stream 连接和专用消费者。首次从最早保留的位点开始，重启后沿用原位点。',
 rocketSourceRequirements:'选择保存的 RocketMQ 连接、单队列主题和任务专用消费组。重启后沿用已保存位点。',
 natsSourceEndpoints:'其他 NATS 地址（逗号分隔，可选）',natsSourceDurable:'任务专用持久消费者前缀',
 natsSourceCredential:'密码或令牌',natsSourceRequirements:'使用已创建、文件持久化的 JetStream。用户名留空时使用令牌。消息在写入同步日志后确认，可写入 PostgreSQL 或转发为 Kafka 的 RivoMesh 事件。',
 pulsarSourceSubscription:'任务专用订阅前缀',
 pulsarSourceRequirements:'使用预先创建的持久非分区 Topic，从最早保留的消息开始。RivoMesh 通过独占订阅采集，写入同步日志后逐条确认，并追加写入 PostgreSQL。',
 pulsarSourceEndpointInvalid:'请填写 Pulsar 二进制地址和匹配的管理地址。',
 redisSourceGroup:'任务专用消费组前缀',
 redisSourceRequirements:'使用已创建的持久 Redis Stream，目标选择 PostgreSQL。RivoMesh 在同步日志成功写入后确认消息，任务重启后继续处理待确认记录。',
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
 rabbitQueueSourceRequirements:'Choose a saved RabbitMQ connection and a dedicated quorum queue. The publisher must assign every persistent message a unique ID.',
 rabbitStreamSourceRequirements:'Choose a saved RabbitMQ Stream connection and a dedicated consumer. The first run starts at the earliest retained offset. Restarts use the saved position.',
 rocketSourceRequirements:'Choose a saved RocketMQ connection, a single-queue topic and a dedicated consumer group. Restarts use the saved position.',
 natsSourceEndpoints:'Additional NATS endpoints (optional, comma-separated)',natsSourceDurable:'Durable consumer prefix for this task',
 natsSourceCredential:'Password or token',natsSourceRequirements:'Use a pre-created file-backed JetStream. A blank username selects token authentication. Records are acknowledged after journaling. Choose PostgreSQL for database rows or Kafka for RivoMesh events.',
 pulsarSourceSubscription:'Subscription prefix for this task',
 pulsarSourceRequirements:'Use a pre-created persistent, non-partitioned topic. An exclusive subscription starts at the earliest retained message, acknowledges each record after journaling and appends to PostgreSQL.',
 pulsarSourceEndpointInvalid:'Enter a Pulsar binary endpoint and a matching admin endpoint.',
 redisSourceGroup:'Consumer group prefix for this task',
 redisSourceRequirements:'Use an existing persistent Redis stream and a PostgreSQL destination. RivoMesh acknowledges messages after journaling and resumes pending entries after restart.',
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
 targets.forEach((target,index)=>{if(target.product==='GBASE_8S')target.metadataSchema=Object.values(target.mappings)[0];if(target.product==='DM'){const root=index===0?$('primary-messaging'):document.querySelectorAll('#extra-targets .messaging-settings')[index-1];target.dm={acknowledgeTextConversions:root.querySelector('[data-field=dmAcknowledgement]').checked};}if(target.product==='HIVE'){const root=index===0?$('primary-messaging'):document.querySelectorAll('#extra-targets .messaging-settings')[index-1];target.hive=hiveSettingsFromForm(root,target.syncMode==='INCREMENTAL_ONLY');}if(target.product==='CLICKHOUSE')target.clickhouse=clickHouseSettingsFromForm(index===0?$('primary-messaging'):document.querySelectorAll('#extra-targets .messaging-settings')[index-1]);if(target.product==='DORIS')target.doris=dorisSettingsFromForm(index===0?$('primary-messaging'):document.querySelectorAll('#extra-targets .messaging-settings')[index-1],target.syncMode==='INCREMENTAL_ONLY');if(target.product==='GBASE_8A'&&target.syncMode==='INCREMENTAL_ONLY'){const root=index===0?$('primary-messaging'):document.querySelectorAll('#extra-targets .messaging-settings')[index-1];target.gbase8a={exportBaseline:{file:root.querySelector('[data-field=gbase8aBaselineFile]').value.trim(),sha256:root.querySelector('[data-field=gbase8aBaselineSha256]').value.trim().toLowerCase()}};}if(messagingProduct(target.product))target.messaging=messageSettings(index===0?$('primary-messaging'):document.querySelectorAll('#extra-targets .messaging-settings')[index-1],target.product);});
 const journal={mode:f.journalMode.value,maxBytes:Number(f.journalMaxMiB.value)*1024*1024,namespace:'sync_log'};if(journal.mode==='EXTERNAL')Object.assign(journal,{product:f.journalProduct.value,namespace:f.journalNamespace.value.trim()});
 if(f.automaticFailover.checked&&automaticFailoverAvailable())
  Object.assign(journal,{replicateLocalJournal:true,automaticFailover:true});
 const mysqlStartGtidSet=f.mysqlStartGtidSet.value.trim();
 const sourceTables=window.RivomeshConnections?.wizardSelectedTables();
 return {formatVersion:1,pipelineId:f.jobId.value.trim(),nodeId:'console-worker',source,databases:dbs,targets,journal,...wizardRuntimeSettings(f),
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
  ||source.rabbitStream||source.rocketmq||source.artemis||source.classic;
 const resource=message&&(message.topic||message.stream||message.queue);
 const consumer=message&&(message.groupId||message.durable||message.subscription||message.consumer);
 lines.push([t('sourceEngine'),[product(type),bindings?.source?.id,source.database,resource,consumer,...scope].filter(Boolean).join(' · ')]);
 const start=config.mysqlStartGtidSet||source.postgresql?.startLsn||source.sqlserver?.startLsn||source.oracle?.startScn;
 const startLabel=start||(source.oracle?.startCut?t('wizardSavedSourceCut')
  :message?.start?t(message.start==='EARLIEST'?'wizardStartEarliest':'wizardStartLatest')
  :['PULSAR','RABBITMQ_STREAM'].includes(type)?t('wizardStartEarliest')
  :message?t('wizardStartQueue'):t('wizardStartDefault'));
 lines.push([t('wizardStartupPosition'),startLabel]);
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
function showStep(){resetWizardProjection();const advice=wizardAdviceConnections();$('wizard-advice').classList.toggle('hidden',!session?.workspaceAdviceAvailable||!advice.source||!advice.sink);$('create-dialog-body').scrollTop=0;[0,1,2].forEach(i=>{$('step-'+i).classList.toggle('hidden',i!==step);$('step-label-'+i).classList.toggle('current',i===step);});$('previous-step').disabled=step===0;$('next-step').classList.toggle('hidden',step===2);$('save-task').classList.toggle('hidden',step!==2);if(step===1){mappingFields();window.RivomeshConnections?.syncWizard();}if(step===2){const config=configFromForm();renderWizardPlan(config);const plan=maskPlan({...config,...connectionBindingPreview()});$('plan-preview').textContent=JSON.stringify(taskPlacementEnabled()?{...ownerSelection(),config:plan}:plan,null,2);}}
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
$('next-step').onclick=()=>{clearWizardErrors();if(!validateStep(step))return;step++;showStep();};$('previous-step').onclick=()=>{clearWizardErrors();step=Math.max(0,step-1);showStep();};$('new-task').onclick=openCreate;$('close-create').onclick=()=>{$('create-dialog').close();clearDraft();};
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
function view(name){
 if(name!==activeView){clusterTaskOpenTicket++;$('cluster-task-lookup-result').textContent='';}
 activeView=name;
 for(const item of ['tasks','adapters','nodes','connections','query-workspace']){
  const current=name===item, navigation=$(item+'-nav');
  $(item+'-view').classList.toggle('hidden',!current);
  navigation.classList.toggle('active',current);
  if(current)navigation.setAttribute('aria-current','page');
  else navigation.removeAttribute('aria-current');
 }
 $('page-title').textContent=t(name);
 mountClusterTaskCatalog();
 window.RivomeshVoters?.setVisible(name==='nodes');
 window.RivomeshConnections?.setVisible(name==='connections');
 window.RivomeshSqlWorkspace?.setVisible(name==='query-workspace');
 if(name==='query-workspace')$('main-content').focus();
}

Object.assign(messages.zh,{runtime:'运行核心',targetId:'目标标识',addTarget:'+ 添加目标实例',removeTarget:'移除此目标',journal:'持久日志',journalMode:'同步日志存储',journalLocal:'本地持久卷（默认，内嵌 H2）',journalExternal:'外部数据库（可选）',journalHelp:'任务日志保存快照和增量事件。Ratis 控制集群使用独立存储。本地模式从原持久卷续传。需要在原卷丢失后续传时，可为已配置数据组的事务型任务导入内置日志复制配置，也可选择外部数据库。',journalQuota:'逻辑负载配额（MiB）',subscriptions:'目标投递状态',acknowledged:'已确认事务序号',resume_target:'恢复此目标',TARGET_RESUME_REQUESTED:'已允许该目标重试原事务。',PARTIAL_FAILURE:'部分目标暂停',ERROR:'源端已阻断',DISCOVERY:'发现对象',PAUSE_PENDING_TARGET_FENCE:'共享暂停已保存，部分目标的隔离尚未确认。',LOCAL_JOURNAL_MIGRATION_REQUIRED:'本机日志只能使用控制台托管目录。导入旧 CLI 日志需要迁移计划；新建任务请删除 journal.path，外部日志不受此限制。',databaseListInvalid:'请使用逗号分隔不同的 database；每项不能为空。',targetIdDuplicate:'每个目标需要不同的标识。',mysqlSourceRequirements:'支持有主键和无主键 InnoDB 表、JSON 和受支持的生成列。请启用 GTID 和 ROW/FULL，并为全量快照授予短时读锁权限。',sourceDatabase:'源数据库（多个用逗号分隔）',targetHelp:'逐库填写目标命名空间。可以添加多个目标，保存后先检查连接与对象。',currentLimit:'各目标独立投递和恢复。使用已有目标表前，请检查结构和空表要求。业务唯一索引按目标策略处理，接管前请校验并恢复所需约束。',step1:'02 · 目标与日志',previewScope:'MySQL → 多种事务目标'});
Object.assign(messages.en,{runtime:'Runtime',targetId:'Target ID',addTarget:'+ Add target instance',removeTarget:'Remove target',journal:'Durable journal',journalMode:'Synchronization journal storage',journalLocal:'Local persistent volume (default, embedded H2)',journalExternal:'External database (optional)',journalHelp:'The task journal stores snapshots and change events. The Ratis control cluster uses separate storage. Local journals resume from the original volume. To recover after volume loss, import a built-in journal replication profile for a transactional task on a configured data group, or choose an external database.',journalQuota:'Logical payload quota (MiB)',subscriptions:'Target deliveries',acknowledged:'Acknowledged transaction sequence',resume_target:'Resume this target',TARGET_RESUME_REQUESTED:'This target may retry its original transaction.',PARTIAL_FAILURE:'Target paused',ERROR:'Source blocked',DISCOVERY:'Discovering objects',PAUSE_PENDING_TARGET_FENCE:'Shared pause saved; some target fences remain unconfirmed.',LOCAL_JOURNAL_MIGRATION_REQUIRED:'Local journals must use the console-managed directory. Existing CLI journals need a migration plan; omit journal.path for new tasks. External journals are unaffected.',databaseListInvalid:'Use comma-separated, distinct, nonempty database names.',targetIdDuplicate:'Each target needs a distinct ID.',mysqlSourceRequirements:'Keyed and keyless InnoDB tables, JSON and supported generated columns are accepted. Enable GTID and ROW/FULL, and grant short snapshot-lock privileges.',sourceDatabase:'Source databases (comma-separated)',targetHelp:'Map each database to a target namespace. You can add more targets. Check connections and objects after saving.',currentLimit:'Targets deliver and recover independently. Check structure and empty-table requirements before using existing tables. Review business indexes and restore required constraints before takeover.',step1:'02 · Targets & journal',previewScope:'MySQL → Transactional targets'});
let extraTargetCounter=1;
Object.assign(messages.zh,{
 sourceEngine:'源产品',sourceJdbc:'源 JDBC URL',pgDatabase:'PostgreSQL 数据库',pgSchemas:'源 Schema（逗号分隔）',pgPublication:'逻辑发布名称',pgSlotPrefix:'逻辑槽前缀',pgFailoverSlot:'使用可切换逻辑槽',pgSecondaryIndexes:'采集 PostgreSQL 二级索引供目标审核',
 pgSourceRequirements:'PostgreSQL 17.12 和 18.7 已验证，17.12 覆盖当前 18 种已实现目标。填写可写主库的地址、数据库及发布名称。切主续传需使用稳定写入入口和已同步逻辑槽。创建后先执行检查。',
 sqlServerSourceRequirements:'2017、2019、2022 和 2025 已通过本机功能验收。请在执行节点安装 SQL Server JDBC 驱动，并为选定表和快照标记表启用 CDC。',
 uniqueIndexPolicy:'业务唯一索引策略',uniquePolicy_DOWNGRADE_BUSINESS:'转成普通索引（默认）',uniquePolicy_PRESERVE:'按目标能力保留唯一约束',
 targetReceiptSchema:'回执 schema',targetReceiptDatabase:'回执数据库',journalNamespaceLabel:'日志命名空间',
 sqlServerStartLsn:'历史 CDC 提交 LSN（可选）',sqlServerStartDatabaseGuid:'历史 LSN 所属的数据库 GUID',
 SQLSERVER_HISTORICAL_START_IDENTITY_REQUIRED:'指定历史起点时，请同时填写 20 位十六进制 LSN 和原库 GUID。',
 SQLSERVER_HISTORICAL_START_UNSUPPORTED_PROFILE:'历史 LSN 用于仅增量的消息目标。',
 SQLSERVER_HISTORICAL_START_DATABASE_CHANGED:'连接的 SQL Server 数据库与历史 LSN 所属数据库不一致。',
 SQLSERVER_HISTORICAL_START_BOUNDARY_UNAVAILABLE:'CDC 保留窗口中找不到此提交 LSN。',
 sqlServerTables:'源表（schema.table，每行一张）',sqlServerFence:'CDC 快照标记表',sqlServerTableListInvalid:'填写 1–200 张互不重复的源表，标记表必须独立。',
 oraclePdb:'可写 PDB 名称',oracleRootService:'CDB 根服务（归档读取）',oraclePdbService:'PDB 服务（读取快照）',oracleTables:'源表（大写 OWNER.TABLE，每行一张）',
 oracleSourceRequirements:'实验性档案。Agent 需安装 Oracle JDBC 驱动。填写 CDB 根和可写 PDB 两个服务，并配置归档模式与全列补充日志。OceanBase 目标使用 MySQL 模式业务租户。Gauss 目标使用 openGauss A 模式。创建后先执行检查。',
 OCEANBASE_ORACLE_BINARY_COLLATION_REQUIRED:'Oracle 源需要能区分大小写和尾部空格的 utf8mb4_0900_bin。请核对 OceanBase 版本和租户。',
 OPENGAUSS_ORACLE_MODE_A_REQUIRED:'Oracle 源的 Gauss 目标需要 openGauss A 模式数据库。请核对版本和数据库兼容模式。',
 OPENGAUSS_ORACLE_TEXT_KEY_COLLATION_REQUIRES_PLAN:'已有目标的文本主键需使用 C 排序规则的 VARCHAR。先检查并迁移目标表结构。',
 oracleVirtualNumeric:'同步受支持的数值虚拟列',oracleTableListInvalid:'填写 1–200 张不重复的表，每张表使用大写 OWNER.TABLE。',sourceJdbcInvalid:'请填写该源数据库的 JDBC URL。'
});
Object.assign(messages.en,{
 sourceEngine:'Source product',sourceJdbc:'Source JDBC URL',pgDatabase:'PostgreSQL database',pgSchemas:'Source schemas (comma-separated)',pgPublication:'Logical publication',pgSlotPrefix:'Logical slot prefix',pgFailoverSlot:'Use a failover logical slot',pgSecondaryIndexes:'Capture PostgreSQL secondary indexes for target review',
 pgSourceRequirements:'Verified on PostgreSQL 17.12 and 18.7. PostgreSQL 17.12 covers all 18 implemented destinations. Provide the writable primary address, database and publication. Failover needs a stable writer endpoint and a synchronized logical slot. Run Check after creating the task.',
 sqlServerSourceRequirements:'Local functional tests cover 2017, 2019, 2022 and 2025. Install Microsoft JDBC on the execution node and enable CDC on the selected tables and snapshot fence table.',
 uniqueIndexPolicy:'Business unique index policy',uniquePolicy_DOWNGRADE_BUSINESS:'Convert to ordinary indexes (default)',uniquePolicy_PRESERVE:'Preserve supported unique constraints',
 targetReceiptSchema:'Receipt schema',targetReceiptDatabase:'Receipt database',journalNamespaceLabel:'Journal namespace',
 sqlServerStartLsn:'Historical CDC commit LSN (optional)',sqlServerStartDatabaseGuid:'Database GUID for the historical LSN',
 SQLSERVER_HISTORICAL_START_IDENTITY_REQUIRED:'Enter both the 20-digit hexadecimal LSN and the original database GUID.',
 SQLSERVER_HISTORICAL_START_UNSUPPORTED_PROFILE:'Historical LSNs require incremental-only message targets.',
 SQLSERVER_HISTORICAL_START_DATABASE_CHANGED:'The connected SQL Server database differs from the database that supplied the LSN.',
 SQLSERVER_HISTORICAL_START_BOUNDARY_UNAVAILABLE:'The CDC retention window no longer contains this commit LSN.',
 sqlServerTables:'Source tables (schema.table, one per line)',sqlServerFence:'CDC snapshot fence table',sqlServerTableListInvalid:'Enter 1–200 distinct source tables and a separate snapshot fence.',
 oraclePdb:'Writable PDB name',oracleRootService:'CDB root service (archive capture)',oraclePdbService:'PDB service (snapshot reads)',oracleTables:'Source tables (uppercase OWNER.TABLE, one per line)',
 oracleSourceRequirements:'Experimental. Install Oracle JDBC on the Agent. Supply the CDB root and writable PDB services with archive mode and all-column supplemental logging. Use a MySQL-mode user tenant for OceanBase and an openGauss A-mode database for Gauss. Run Check after creating the task.',
 OCEANBASE_ORACLE_BINARY_COLLATION_REQUIRED:'Oracle sources require utf8mb4_0900_bin with distinct case and trailing spaces. Check the OceanBase version and tenant.',
 OPENGAUSS_ORACLE_MODE_A_REQUIRED:'Oracle sources require an openGauss A-mode database for the Gauss target. Check the version and database compatibility mode.',
 OPENGAUSS_ORACLE_TEXT_KEY_COLLATION_REQUIRES_PLAN:'Existing target text keys need VARCHAR with C collation. Review and migrate the target table first.',
 oracleVirtualNumeric:'Sync supported numeric virtual columns',oracleTableListInvalid:'Enter 1–200 distinct tables using uppercase OWNER.TABLE.',sourceJdbcInvalid:'Enter a JDBC URL for this source engine.'
});
function wizardSource(){return $('create-form').elements.sourceType.value;}
const messageSourceCatalog={KAFKA:['kafka','kafkaSourceRequirements'],REDIS_STREAMS:['redis','redisSourceRequirements'],
 PULSAR:['pulsar','pulsarSourceRequirements'],NATS_JETSTREAM:['jetstream','natsSourceRequirements'],
 RABBITMQ_QUEUE:['rabbitmq','rabbitQueueSourceRequirements'],RABBITMQ_STREAM:['rabbitmq','rabbitStreamSourceRequirements'],
 ROCKETMQ:['rocketmq','rocketSourceRequirements'],ACTIVEMQ_ARTEMIS:['artemis','artemisSourceRequirements'],
 ACTIVEMQ_CLASSIC:['classic','classicSourceRequirements']};
function messageSource(type=wizardSource()){return Object.hasOwn(messageSourceCatalog,type);}
function oracleTables(){return $('create-form').elements.oracleTables.value.split(/[,\n]/).map(name=>name.trim()).filter(Boolean);}
function sqlServerTables(){return $('create-form').elements.sqlServerTables.value.split(/[,\n]/).map(name=>name.trim()).filter(Boolean);}
function sourceDatabases(){
 const f=$('create-form').elements,type=wizardSource();
 if(messageSource(type))return [messageSourceCatalog[type][0]];
 if(type==='ORACLE'||type==='SQLSERVER')return [...new Set((type==='ORACLE'?oracleTables():sqlServerTables()).map(table=>table.split('.')[0]))];
 return (type==='POSTGRESQL'?f.pgSchemas:f.sourceDatabase).value.split(',').map(name=>name.trim()).filter(Boolean);
}
function clearDraft(){window.RivomeshConnections?.endWizard();$('create-form').reset();$('extra-targets').replaceChildren();$('first-extra-mappings').replaceChildren();$('primary-messaging').replaceChildren();$('primary-table-routes').replaceChildren();$('primary-table-routes').open=false;}
function sourceMode(){
 const f=$('create-form').elements;
 for(const option of f.sourceType.options){
  option.disabled=option.value!=='MYSQL'&&!capabilities.some(entry=>entry.role==='SOURCE'&&entry.id===option.value&&['AVAILABLE','VERIFIED','EXPERIMENTAL','PARTIALLY_VERIFIED'].includes(entry.status));
 }
 if(!f.sourceType.value||f.sourceType.selectedOptions[0]?.disabled)f.sourceType.value='MYSQL';
 window.RivomeshConnections?.decorateProduct(f.sourceType);
 const type=wizardSource();
 if(type==='MYSQL')f.clusterId.removeAttribute('pattern');
 else f.clusterId.pattern='[A-Za-z0-9][A-Za-z0-9._-]{0,127}';
 document.querySelectorAll('[data-wizard-source]').forEach(section=>{
  const active=section.dataset.wizardSource===type;
  section.classList.toggle('hidden',!active);
  section.querySelectorAll('input,textarea,select').forEach(input=>input.disabled=!active);
 });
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
 requirements.dataset.i18n=messageSourceCatalog[type]?.[1]||({POSTGRESQL:'pgSourceRequirements',ORACLE:'oracleSourceRequirements',SQLSERVER:'sqlServerSourceRequirements'}[type]||'mysqlSourceRequirements');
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
$('create-form').elements.journalProduct.onchange=()=>window.RivomeshConnections?.syncWizard();
function automaticFailoverAvailable(){
 const form=$('create-form').elements;
 return Boolean(session?.ratisTaskCommands)&&wizardSource()==='MYSQL'&&form.journalMode.value==='LOCAL'
  &&form.targetType.value==='POSTGRESQL'&&form.syncMode.value==='SNAPSHOT_AND_INCREMENTAL'
  &&Array.from(document.querySelectorAll('#extra-targets .target-settings')).every(card=>
   card.querySelector('[data-field=product]').value==='POSTGRESQL'
    &&card.querySelector('[data-field=syncMode]').value==='SNAPSHOT_AND_INCREMENTAL');
}
function updateAutomaticFailover(){
 const available=automaticFailoverAvailable(),field=$('create-form').elements.automaticFailover;
 $('automatic-failover-options').classList.toggle('hidden',!available);
 field.disabled=!available;
 if(!available)field.checked=false;
}
function makeInput(label,field,value,type='text'){const box=text('label'),span=text('span',t(label));span.dataset.i18n=label;const input=document.createElement('input');input.dataset.field=field;input.value=value||'';input.type=type;input.required=type!=='password';if(type==='password')input.autocomplete='new-password';box.append(span,input);return box;}
const routeFields={sourceDatabase:'tableRoutingSource',sourceTable:'tableRoutingTable',
 targetNamespace:'tableRoutingNamespace',targetTable:'tableRoutingDestination'};
function configureTableRoutes(root,product){
 const supported=!messageSource()&&['POSTGRESQL','GAUSS','OPENGAUSS','KINGBASE','MYSQL','OCEANBASE','GBASE_8C','GBASE_8A','GBASE_8S','DM','ORACLE','SQLSERVER','CLICKHOUSE','DORIS','HIVE'].includes(product);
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
function mappingRows(root,databases){const values=new Map([...root.querySelectorAll('input')].map(input=>[input.dataset.database,input.value]));root.replaceChildren();databases.forEach(database=>{const box=text('label'),input=document.createElement('input');box.append(text('span',database+' → schema / database / namespace'));input.required=true;input.dataset.database=database;input.value=values.get(database)||'';box.append(input);root.append(box);});}
function mappingFields(){const dbs=sourceDatabases();$('primary-map-source').textContent=dbs.length?dbs[0]+' → schema / database / namespace':'';mappingRows($('first-extra-mappings'),dbs.slice(1));document.querySelectorAll('#extra-targets .mapping-fields').forEach(root=>mappingRows(root,dbs));}
function defaultUrl(product){if(product==='GBASE_8A')return 'jdbc:gbase://127.0.0.1:5258/warehouse';if(product==='ORACLE')return 'jdbc:oracle:thin:@//127.0.0.1:1521/FREEPDB1';if(product==='SQLSERVER')return 'jdbc:sqlserver://127.0.0.1:1433;databaseName=warehouse;encrypt=true';if(product==='GBASE_8S')return 'jdbc:gbasedbt-sqli://127.0.0.1:9088/rivosync:GBASEDBTSERVER=gbase01;DB_LOCALE=zh_CN.utf8;CLIENT_LOCALE=zh_CN.utf8;DELIMIDENT=Y';if(product==='GBASE_8C')return 'jdbc:gbase8c://127.0.0.1:5432/postgres?connectTimeout=10&socketTimeout=30';if(product==='DM')return 'jdbc:dm://127.0.0.1:5236?connectTimeout=5000&socketTimeout=30000';if(product==='KINGBASE')return 'jdbc:kingbase8://127.0.0.1:54321/test?connectTimeout=10&socketTimeout=30';if(product==='HIVE')return 'jdbc:hive2://127.0.0.1:10000/default';if(product==='OCEANBASE')return 'jdbc:mysql://127.0.0.1:2881/?useSSL=false&connectTimeout=5000&socketTimeout=30000';if(product==='DORIS')return 'jdbc:mysql://127.0.0.1:9030/?useSSL=false&connectTimeout=5000&socketTimeout=30000';if(product==='ACTIVEMQ_CLASSIC')return 'activemq://127.0.0.1:61616';if(product==='CLICKHOUSE')return 'http://127.0.0.1:8123';if(product==='ACTIVEMQ_ARTEMIS')return 'artemis://127.0.0.1:61616';if(product==='ROCKETMQ')return 'rocketmq://127.0.0.1:9876';if(product==='PULSAR')return 'pulsar://127.0.0.1:6650';if(product==='REDIS_STREAMS')return 'redis://127.0.0.1:6379/0';if(product==='KAFKA')return 'kafka://127.0.0.1:9092';if(product==='RABBITMQ')return 'amqp://127.0.0.1:5672';if(product==='NATS_JETSTREAM')return 'nats://127.0.0.1:4222';return product==='MYSQL'?'jdbc:mysql://127.0.0.1:3306/?useSSL=false&allowPublicKeyRetrieval=true&connectTimeout=10000&socketTimeout=30000':product==='POSTGRESQL'?'jdbc:postgresql://127.0.0.1:5432/business?connectTimeout=10&socketTimeout=30':'jdbc:postgresql://127.0.0.1:8000/gaussdb?prepareThreshold=0&connectTimeout=10&socketTimeout=30';}
function addTarget(){const card=text('section','','target-settings'),header=text('header'),remove=text('button',t('removeTarget'),'quiet');remove.type='button';remove.dataset.i18n='removeTarget';header.append(text('h3',t('targetInstance')+' '+(extraTargetCounter+1)),remove);remove.onclick=()=>{card.remove();updateAutomaticFailover();};const id=document.createElement('input');id.type='hidden';id.dataset.field='id';id.value='target-'+(++extraTargetCounter);card.append(header,id);const typeLabel=text('label'),typeSpan=text('span',t('targetType')),select=document.createElement('select');typeSpan.dataset.i18n='targetType';select.dataset.field='product';['POSTGRESQL','OPENGAUSS','GAUSSDB','MYSQL','ORACLE','SQLSERVER','OCEANBASE','GBASE_8A','GBASE_8C','GBASE_8S','KINGBASE','DM','RABBITMQ','NATS_JETSTREAM','KAFKA','REDIS_STREAMS','PULSAR','ROCKETMQ','ACTIVEMQ_ARTEMIS','ACTIVEMQ_CLASSIC','CLICKHOUSE','DORIS','HIVE'].forEach(product=>{const label=product==='GAUSSDB'?t('gaussDistributedPending'):(window.RivomeshConnections?.productLabel(product)||product);const option=text('option',label);option.value=product;if(product==='GAUSSDB')option.dataset.i18n='gaussDistributedPending';select.append(option);});typeLabel.append(typeSpan,select);const slot=text('div','','wizard-target-slot'),reset=text('p','','subtle');reset.dataset.targetChange='';reset.hidden=true;reset.setAttribute('role','status');card.append(typeLabel,slot,reset,makeInput('jdbcUrl','url',defaultUrl('POSTGRESQL')));select.onchange=()=>{card.querySelector('[data-field=url]').value=defaultUrl(select.value);targetMode(card);window.RivomeshConnections?.syncWizard();};const fields=text('div','','form-grid');fields.append(makeInput('metadataSchema','metadataSchema','sync_meta'),makeSelect('uniqueIndexPolicy','uniquePolicy',['DOWNGRADE_BUSINESS','PRESERVE']),makeSelect('syncMode','syncMode',['SNAPSHOT_AND_INCREMENTAL','SNAPSHOT_ONLY','INCREMENTAL_ONLY']),makeSelect('businessStructurePolicy','businessStructurePolicy',['CREATE_IF_MISSING','USE_EXISTING']));card.append(fields);const messaging=text('div','','messaging-settings hidden');card.append(messaging);const mappings=text('div','','form-grid mapping-fields');mappingRows(mappings,sourceDatabases());card.append(mappings,text('details','','table-routes hidden'));$('extra-targets').append(card);targetMode(card);window.RivomeshConnections?.syncWizard();updateAutomaticFailover();}
Object.assign(messages.zh,{targetSchema:'目标 schema / database / 消息命名空间',jdbcUrl:'连接地址 / JDBC URL',kafkaSecurity:'Kafka 连接认证',kafkaMechanism:'Kafka SASL 机制',messageTopic:'Kafka 专用 Topic',messageStream:'持久 Stream 名称',messageToken:'NATS 访问令牌（可选）',messageReplicas:'Broker 副本数',messageMaxKiB:'单条消息上限（KiB）',messageHelp:'消息目标使用确认后至少一次投递。消费者必须按事件 ID 去重，按事务边界与计数重组；暂停不能撤回在途消息。',targetHelp:'逐库填写目标 schema/database 或消息命名空间，可添加多个目标。支持 Gauss、PostgreSQL、MySQL、RabbitMQ、NATS JetStream、Kafka、Redis Streams、Pulsar。高级 TLS 和多地址可导入 YAML。',previewScope:'数据库迁移与同步',RABBIT_UNROUTABLE:'RabbitMQ 未找到路由队列，投递已暂停。检查队列后恢复此目标。',BROKER_AUTHENTICATION_REJECTED:'Broker 拒绝认证，请检查凭据。',JETSTREAM_CONFIGURATION_REQUIRES_PLAN:'JetStream 所有权、持久化或保留策略不符，需要调整配置。'});
Object.assign(messages.en,{targetSchema:'Target schema / database / message namespace',jdbcUrl:'Connection / JDBC URL',kafkaSecurity:'Kafka security protocol',kafkaMechanism:'Kafka SASL mechanism',messageTopic:'Dedicated Kafka topic',messageStream:'Durable stream name',messageToken:'NATS token (optional)',messageReplicas:'Broker replicas',messageMaxKiB:'Maximum message size (KiB)',messageHelp:'Confirmed at-least-once events. Consumers must deduplicate event IDs and assemble transaction boundaries/counts. Pause cannot retract in-flight messages.',targetHelp:'Map each database to a schema/database or message namespace and add destinations. Gauss, PostgreSQL, MySQL, RabbitMQ, NATS JetStream, Kafka, Redis Streams and Pulsar are implemented. Import YAML for advanced TLS/multiple endpoints.',previewScope:'Database migration and synchronization',RABBIT_UNROUTABLE:'RabbitMQ returned an unroutable publication. Repair the queue and resume this target.',BROKER_AUTHENTICATION_REJECTED:'Broker authentication was rejected. Check credentials.',JETSTREAM_CONFIGURATION_REQUIRES_PLAN:'JetStream ownership, persistence or retention differs; review its configuration.'});
function makeSelect(label,field,values){const box=text('label'),span=text('span',t(label)),select=document.createElement('select');span.dataset.i18n=label;select.dataset.field=field;values.forEach(value=>{const option=text('option',value);option.value=value;select.append(option);});box.append(span,select);return box;}
function messagingProduct(product){return ['RABBITMQ','NATS_JETSTREAM','KAFKA','REDIS_STREAMS','PULSAR','ROCKETMQ','ACTIVEMQ_ARTEMIS','ACTIVEMQ_CLASSIC'].includes(product);}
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
function messageSettings(root,product){const value=name=>root.querySelector('[data-field='+name+']').value,result={replicas:Number(value('replicas')),maxMessageBytes:Number(value('maxKiB'))*1024,autoCreate:wizardSource()!=='KAFKA'};if(product==='NATS_JETSTREAM')Object.assign(result,{stream:value('stream').trim()});if(product==='REDIS_STREAMS')result.stream=value('stream').trim();if(product==='PULSAR')Object.assign(result,{topic:value('topic').trim(),adminUrl:value('adminUrl').trim(),cluster:value('cluster').trim()});if(product==='ACTIVEMQ_CLASSIC')Object.assign(result,{stream:value('stream').trim(),broker:value('broker').trim(),adminUrl:value('adminUrl').trim()});if(product==='ACTIVEMQ_ARTEMIS')Object.assign(result,{stream:value('stream').trim(),broker:value('broker').trim()});if(product==='ROCKETMQ'){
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
 wizardRuntimeSettings:'高级运行参数',wizardRuntimeSettingsHelp:'通常可保留默认值。分块行数用于全量，轮询与重试间隔单位为毫秒。',
 wizardRouteShard:'分片键',wizardRouteShardBucket:'桶',
 wizardStartupPosition:'配置的起点',wizardStartDefault:'由同步方式确定',wizardStartEarliest:'最早保留消息',
 wizardStartLatest:'最新消息',wizardStartQueue:'队列当前可消费消息',wizardSavedSourceCut:'已配置的来源切点',
 wizardPlanJson:'查看配置 JSON',wizardStructureConnectorPolicy:'此产品按连接器规则建表，使用已有结构模式暂未开放。',
 wizardStructurePolicyHelp:'已有匹配表时可选择使用已有结构，并在下一步预检。',
 wizardScope:'同步对象范围',wizardScopeNamespace:'整个库或 Schema',wizardScopeTables:'仅同步勾选的表',
 SOURCE_TABLE_SELECTION_INVALID:'请为每个源库或 Schema 勾选至少一张表。',
 SOURCE_SELECTED_TABLE_NOT_VISIBLE:'源端存在无法访问的已选表，请检查对象名称和账号权限。',
 POSTGRESQL_PUBLICATION_TABLE_SELECTION_MISMATCH:'PostgreSQL 发布的表必须与所选表一致。'
});
Object.assign(messages.en,{
 configurationChunk:'Snapshot chunk rows',configurationPoll:'Polling interval (ms)',configurationRetry:'Retry interval (ms)',
 wizardRuntimeSettings:'Advanced runtime settings',wizardRuntimeSettingsHelp:'The defaults suit most tasks. Chunk rows apply to the snapshot. Poll and retry intervals are in milliseconds.',
 wizardRouteShard:'Shard key',wizardRouteShardBucket:'bucket',
 wizardStartupPosition:'Configured starting position',wizardStartDefault:'Follows the synchronization mode',
 wizardStartEarliest:'Earliest retained message',wizardStartLatest:'Latest message',wizardStartQueue:'Messages available in the queue',
 wizardSavedSourceCut:'Configured source cut',wizardPlanJson:'View configuration JSON',wizardStructureConnectorPolicy:'This connector manages table creation. The existing-structure policy is unavailable for this product.',
 wizardStructurePolicyHelp:'If matching tables already exist, select Use existing structure and check them in the review step.',
 wizardScope:'Synchronization scope',wizardScopeNamespace:'Entire database or schema',wizardScopeTables:'Selected tables only',
 SOURCE_TABLE_SELECTION_INVALID:'Select at least one table for each source database or schema.',
 SOURCE_SELECTED_TABLE_NOT_VISIBLE:'A selected table is missing or inaccessible. Check the name and account permissions.',
 POSTGRESQL_PUBLICATION_TABLE_SELECTION_MISMATCH:'The PostgreSQL publication must contain exactly the selected tables.'
});
Object.assign(messages.zh,{targetInstance:'目标',targetProductChanged:'目标产品已切换，请重新选择连接和目标映射。'});
Object.assign(messages.en,{targetInstance:'Destination',targetProductChanged:'Destination product changed. Select a connection and mappings for this destination.'});
function targetMode(card){
 const f=$('create-form').elements,select=card?card.querySelector('[data-field=product]'):f.targetType;
 const type=wizardSource(),allowed=['POSTGRESQL','ORACLE'].includes(type)?['POSTGRESQL','MYSQL','OCEANBASE','CLICKHOUSE','DORIS','HIVE','GAUSS','OPENGAUSS','KINGBASE','DM','GBASE_8C']:null;
 for(const option of select.options){
  const sharedMessaging=messagingProduct(option.value);
  option.disabled=messageSource(type)?option.value!=='POSTGRESQL'&&(!['KAFKA','NATS_JETSTREAM'].includes(type)||option.value!=='KAFKA')
   :option.value==='GAUSSDB'||Boolean(allowed&&!allowed.includes(option.value)&&!sharedMessaging);
 }
 if(!select.value||select.selectedOptions[0]?.disabled){
  select.value='POSTGRESQL';
  const url=card?card.querySelector('[data-field=url]'):f.targetUrl;
  url.value=defaultUrl(select.value);
 }
 window.RivomeshConnections?.decorateProduct(select);
 const product=select.value,messaging=messagingProduct(product),doris=product==='DORIS',hive=product==='HIVE',dm=product==='DM',clickhouse=product==='CLICKHOUSE',root=card?card.querySelector('.messaging-settings'):$('primary-messaging');
 if(select.dataset.configuredProduct&&select.dataset.configuredProduct!==product)resetTargetDraft(card,f,root);
 select.dataset.configuredProduct=product;
 if(!root.children.length){root.append(text('p',t('messageHelp'),'callout'),makeInput('messageStream','stream','RIVOMESH'),makeInput('messageTopic','topic','rivomesh.events'),makeInput('rabbitReceiptStream','rabbitReceiptStream','','checkbox'),makeInput('pulsarAdmin','adminUrl','http://127.0.0.1:8080'),makeInput('pulsarCluster','cluster','standalone'),makeInput('rocketBroker','broker','broker-a'),makeInput('rocketRetention','minimumRetentionHours','87600','number'),makeInput('rocketControllerEndpoints','rocketmqControllerEndpoints',''),makeSelect('kafkaSecurity','securityProtocol',['PLAINTEXT','SSL','SASL_PLAINTEXT','SASL_SSL']),makeSelect('kafkaMechanism','saslMechanism',['PLAIN','SCRAM-SHA-256','SCRAM-SHA-512']),makeInput('messageReplicas','replicas','1','number'),makeInput('messageMaxKiB','maxKiB','1024','number'),makeSelect('clickHouseKeeperReplicas','keeperReplicas',['0','3','4','5','6','7','8','9']),makeInput('dorisLoadUrl','dorisLoadUrl','http://127.0.0.1:8040'),makeInput('dorisRedirectOrigins','dorisRedirectOrigins',''),makeInput('dorisReplicas','dorisReplicas','3','number'),makeInput('dorisBuckets','dorisBuckets','4','number'),makeSelect('dorisIndexes','dorisIndexes',['INVERTED','NONE']),makeInput('dmAcknowledgement','dmAcknowledgement','','checkbox'),makeInput('hiveAcknowledgement','hiveAcknowledgement','','checkbox'),makeInput('hiveTimeout','hiveTimeout','300','number'));root.querySelector('[data-field=hiveTimeout]').min=1;root.querySelector('[data-field=hiveTimeout]').max=1800;root.querySelector('[data-field=dorisRedirectOrigins]').required=false;root.querySelector('[data-field=dorisReplicas]').min=1;root.querySelector('[data-field=dorisReplicas]').max=5;root.querySelector('[data-field=dorisBuckets]').min=1;root.querySelector('[data-field=dorisBuckets]').max=64;root.querySelector('[data-field=minimumRetentionHours]').min=1;root.querySelector('[data-field=minimumRetentionHours]').max=2147483647;root.querySelector('[data-field=replicas]').min=1;root.querySelector('[data-field=replicas]').max=5;root.querySelector('[data-field=rocketmqControllerEndpoints]').required=false;root.querySelector('[data-field=maxKiB]').min=1;root.querySelector('[data-field=maxKiB]').max=16384;}
 const standalone=root.querySelector('[data-field=keeperReplicas] option[value="0"]');
 if(!root.querySelector('[data-field=listenerName]')){
  const listener=makeInput('pulsarListenerName','listenerName','');
  const input=listener.querySelector('input');
  input.required=false;input.maxLength=128;input.pattern='[A-Za-z0-9][A-Za-z0-9._\\-]{0,127}';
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
 if(root.dataset.product&&root.dataset.product!==product){if(product==='ROCKETMQ')root.querySelector('[data-field=cluster]').value='BusinessCluster';if(product==='PULSAR'){root.querySelector('[data-field=cluster]').value='standalone';root.querySelector('[data-field=adminUrl]').value='http://127.0.0.1:8080';}if(product==='RABBITMQ'){root.querySelector('[data-field=adminUrl]').value='http://127.0.0.1:15672';root.querySelector('[data-field=rabbitReceiptStream]').checked=false;}if(product==='ACTIVEMQ_CLASSIC'){root.querySelector('[data-field=broker]').value='rivomesh-core';root.querySelector('[data-field=stream]').value='rivomesh';root.querySelector('[data-field=adminUrl]').value='http://127.0.0.1:8161/api/jolokia/';}if(product==='ACTIVEMQ_ARTEMIS'){root.querySelector('[data-field=broker]').value='';root.querySelector('[data-field=stream]').value='rivomesh';}}
 const streamCaption=root.querySelector('[data-field=stream]').previousElementSibling;streamCaption.dataset.i18n=['ACTIVEMQ_ARTEMIS','ACTIVEMQ_CLASSIC'].includes(product)?'artemisQueuePrefix':'messageStream';streamCaption.textContent=t(streamCaption.dataset.i18n);const brokerCaption=root.querySelector('[data-field=broker]').previousElementSibling;brokerCaption.dataset.i18n=product==='ACTIVEMQ_CLASSIC'?'classicBroker':product==='ACTIVEMQ_ARTEMIS'?'artemisBrokerName':'rocketBroker';brokerCaption.textContent=t(brokerCaption.dataset.i18n);const topicCaption=root.querySelector('[data-field=topic]').previousElementSibling;topicCaption.dataset.i18n=product==='ROCKETMQ'?'rocketTopicPrefix':'messageTopic';topicCaption.textContent=t(topicCaption.dataset.i18n);const clusterCaption=root.querySelector('[data-field=cluster]').previousElementSibling;clusterCaption.dataset.i18n=product==='ROCKETMQ'?'rocketCluster':'pulsarCluster';clusterCaption.textContent=t(clusterCaption.dataset.i18n);const copies=root.querySelector('[data-field=replicas]').previousElementSibling;copies.dataset.i18n=product==='ACTIVEMQ_ARTEMIS'?'artemisCopies':product==='PULSAR'?'pulsarCopies':'messageReplicas';copies.textContent=t(copies.dataset.i18n);root.dataset.product=product;const topic=root.querySelector('[data-field=topic]');if(product==='PULSAR'&&!topic.value.startsWith('persistent://'))topic.value='persistent://public/default/rivomesh_events';if(product==='KAFKA'&&topic.value.startsWith('persistent://'))topic.value='rivomesh.events';if(product==='ROCKETMQ'&&!/^[A-Za-z][A-Za-z0-9_-]{0,47}$/.test(topic.value))topic.value='rivomesh_events';const replicaCount=root.querySelector('[data-field=replicas]');
 replicaCount.min=1;replicaCount.max=['ROCKETMQ','ACTIVEMQ_ARTEMIS','ACTIVEMQ_CLASSIC'].includes(product)?1:5;
 replicaCount.readOnly=product==='ROCKETMQ';
 if(['ROCKETMQ','ACTIVEMQ_ARTEMIS','ACTIVEMQ_CLASSIC'].includes(product))replicaCount.value='1';
 if(product==='ROCKETMQ')refreshRocketControllers(root);
 root.querySelector('[data-field=rocketmqControllerEndpoints]').oninput=()=>refreshRocketControllers(root);
 const adminCaption=root.querySelector('[data-field=adminUrl]').previousElementSibling;adminCaption.dataset.i18n=product==='ACTIVEMQ_CLASSIC'?'classicAdmin':product==='RABBITMQ'?'rabbitAdmin':'pulsarAdmin';adminCaption.textContent=t(adminCaption.dataset.i18n);const help=root.querySelector('p');help.dataset.i18n=product==='DM'?'dmHelp':product==='GBASE_8S'?'gbase8sHelp':product==='GBASE_8C'?'gbase8cHelp':product==='KINGBASE'?'kingbaseHelp':product==='HIVE'?'hiveHelp':product==='OCEANBASE'?'oceanBaseHelp':product==='DORIS'?'dorisHelp':product==='CLICKHOUSE'?'clickHouseHelp':product==='ACTIVEMQ_CLASSIC'?'classicHelp':product==='ACTIVEMQ_ARTEMIS'?'artemisHelp':product==='ROCKETMQ'?'rocketHelp':'messageHelp';help.textContent=t(help.dataset.i18n);root.classList.toggle('hidden',!messaging&&!doris&&product!=='CLICKHOUSE'&&product!=='OCEANBASE'&&product!=='KINGBASE'&&product!=='GBASE_8C'&&product!=='GBASE_8S'&&!hive&&!dm);root.querySelectorAll('input,select').forEach(input=>{
   const field=input.dataset.field;let visible=messaging;
   if(field==='stream')visible=['NATS_JETSTREAM','REDIS_STREAMS','ACTIVEMQ_ARTEMIS','ACTIVEMQ_CLASSIC'].includes(product);
   if(field==='listenerName')visible=product==='PULSAR';
   if(field==='topic')visible=['KAFKA','PULSAR','ROCKETMQ'].includes(product);
   if(field==='rabbitReceiptStream'){visible=product==='RABBITMQ';input.required=false;}
   if(field==='adminUrl'){
    visible=['PULSAR','ACTIVEMQ_CLASSIC'].includes(product)||product==='RABBITMQ'&&root.querySelector('[data-field=rabbitReceiptStream]').checked;
    input.required=visible;
   }if(field==='cluster')visible=['PULSAR','ROCKETMQ'].includes(product);if(field==='broker'){visible=['ROCKETMQ','ACTIVEMQ_ARTEMIS','ACTIVEMQ_CLASSIC'].includes(product);input.required=['ROCKETMQ','ACTIVEMQ_CLASSIC'].includes(product);}if(field==='minimumRetentionHours'||field==='rocketmqControllerEndpoints')visible=product==='ROCKETMQ';
   if(field==='securityProtocol')visible=product==='KAFKA';
   if(field==='saslMechanism')visible=product==='KAFKA'&&root.querySelector('[data-field=securityProtocol]').value.startsWith('SASL_');
   if(field.startsWith('doris'))visible=doris;if(field.startsWith('hive'))visible=hive;if(field==='dmAcknowledgement')visible=dm;if(field==='keeperReplicas')visible=clickhouse;if(field==='maxKiB')visible=messaging||doris||hive;input.disabled=!visible;input.parentElement.classList.toggle('hidden',!visible);
 });
 root.querySelector('[data-field=rabbitReceiptStream]').onchange=()=>targetMode(card);root.querySelector('[data-field=securityProtocol]').onchange=()=>targetMode(card);metadata.disabled=messaging||product==='GBASE_8S';
 metadata.parentElement.classList.toggle('hidden',metadata.disabled);
 const caption=metadata.previousElementSibling;
 caption.dataset.i18n=['MYSQL','OCEANBASE','CLICKHOUSE','DORIS','HIVE','GBASE_8A'].includes(product)
  ?'targetReceiptDatabase':'targetReceiptSchema';
 caption.textContent=t(caption.dataset.i18n);
 configureTableRoutes(card?card.querySelector('.table-routes'):$('primary-table-routes'),product);
 const syncMode=card?card.querySelector('[data-field=syncMode]'):f.syncMode;
 const businessStructure=card?card.querySelector('[data-field=businessStructurePolicy]'):f.businessStructurePolicy;
 businessStructure.disabled=!['POSTGRESQL','MYSQL'].includes(product);
 const structureField=businessStructure.closest('label');
 structureField.classList.toggle('hidden',messaging);
 if(businessStructure.disabled)businessStructure.value='CREATE_IF_MISSING';
 let policyNote=structureField.querySelector('[data-wizard-structure-note]');
 if(!policyNote){
  policyNote=text('small','','subtle');policyNote.dataset.wizardStructureNote='';
  structureField.append(policyNote);
 }
 policyNote.dataset.i18n=businessStructure.disabled?'wizardStructureConnectorPolicy':'wizardStructurePolicyHelp';
 policyNote.textContent=t(policyNote.dataset.i18n);
 for(const option of businessStructure.options){
  option.dataset.i18n='structurePolicy_'+option.value;
  option.textContent=t(option.dataset.i18n);
 }
 const source=wizardSource();
 const verifiedBaselineSupported=product==='POSTGRESQL'&&['MYSQL','POSTGRESQL'].includes(source)
  ||['MYSQL','SQLSERVER','GAUSS','OPENGAUSS','KINGBASE','GBASE_8C','GBASE_8S','OCEANBASE','ORACLE','DM'].includes(product)&&source==='MYSQL';
 const keeper=root.querySelector('[data-field=keeperReplicas]');
 const clickHouseChanges=product==='CLICKHOUSE'&&source==='MYSQL'&&Number(keeper.value||0)===0;
 const dorisChanges=doris&&source==='MYSQL';
 const gbase8aChanges=product==='GBASE_8A'&&source==='MYSQL';
 const hiveChanges=hive&&source==='MYSQL';
 const changesOnlySupported=messageSource(source)||messaging||verifiedBaselineSupported||clickHouseChanges||dorisChanges||gbase8aChanges||hiveChanges;
 keeper.onchange=()=>targetMode(card);
 if(syncMode.dataset.product!==product||syncMode.dataset.messageSource!==String(messageSource(source))){
  syncMode.dataset.product=product;
  syncMode.dataset.messageSource=String(messageSource(source));
  if(syncMode.value!=='SNAPSHOT_ONLY')syncMode.value=messaging?'INCREMENTAL_ONLY':'SNAPSHOT_AND_INCREMENTAL';
 }
 if(messageSource(source))syncMode.value='INCREMENTAL_ONLY';
 else if(!changesOnlySupported&&syncMode.value==='INCREMENTAL_ONLY')syncMode.value='SNAPSHOT_AND_INCREMENTAL';
 for(const option of syncMode.options){
  option.disabled=messageSource(source)?option.value!=='INCREMENTAL_ONLY':option.value==='INCREMENTAL_ONLY'&&!changesOnlySupported;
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
  hint.textContent=t(hiveBaseline?'targetHiveBaselineHint':gbase8aBaseline?'targetGbase8aBaselineHint':dorisBaseline?'targetDorisBaselineHint':clickHouseBaseline?'targetClickHouseBaselineHint':
   analyticalChanges?'targetAnalyticalChangesHint':product==='OCEANBASE'?'targetOceanBaseBaselineHint':
   product==='ORACLE'?'targetOracleBaselineHint':
   product==='GBASE_8S'?'targetGbase8sBaselineHint':
   product==='DM'?'targetDmBaselineHint':
   ['GAUSS','OPENGAUSS'].includes(product)?'targetOpenGaussBaselineHint':'targetBaselineHint');
 }
 const uniquePolicy=card?card.querySelector('[data-field=uniquePolicy]'):f.uniquePolicy;
 const fixed=baseline||messaging||['GBASE_8A','CLICKHOUSE','DORIS','HIVE'].includes(product);
 for(const option of uniquePolicy.options){
  option.dataset.i18n='uniquePolicy_'+option.value;option.textContent=t(option.dataset.i18n);
  option.disabled=fixed&&option.value==='PRESERVE';
 }
 if(fixed)uniquePolicy.value='DOWNGRADE_BUSINESS';
 uniquePolicy.disabled=messaging;uniquePolicy.parentElement.classList.toggle('hidden',messaging);
}

function maskPlan(value){if(Array.isArray(value))return value.map(maskPlan);if(value&&typeof value==='object'){const result={};Object.entries(value).forEach(([key,item])=>result[key]=/password|token|secret/i.test(key)?'••••':/url$/i.test(key)&&typeof item==='string'?item.replace(/\/\/[^/@]+@/,'//••••@').replace(/([?&;](?:password|sslpassword|token|access_token|secret)=)[^&]*/ig,'$1••••'):maskPlan(item));return result;}return value;}
function validateStep(index){const f=$('create-form').elements;
 if(window.RivomeshConnections?.wizardSelectionsValid(index===0?'SOURCE':'SINK')===false)return false;
 if(index===0){
  const type=wizardSource();
  if(type==='KAFKA'){
   const addresses=kafkaBootstrap(f.kafkaSourceBootstrap.value);
   const valid=addresses.length<=20&&new Set(addresses.map(value=>value.toLowerCase())).size===addresses.length
    &&addresses.every(value=>{const m=/^(?:\[[a-f0-9:.]+\]|[a-z0-9][a-z0-9._-]*):([0-9]{1,5})$/i.exec(value);
     return m&&Number(m[1])>0&&Number(m[1])<=65535;});
   f.kafkaSourceBootstrap.setCustomValidity(valid?'':t('kafkaSourceBootstrapInvalid'));
  }else if(type==='REDIS_STREAMS'){
   const endpoint=f.redisSourceUrl.value.trim();
   f.redisSourceUrl.setCustomValidity(/^rediss?:\/\/(\[[a-f0-9:.]+\]|[a-z0-9][a-z0-9._-]*)(?::[0-9]{1,5})?(?:\/[0-9]+)?$/i.test(endpoint)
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
   for(const field of [f.oracleRootUrl,f.oraclePdbUrl])field.setCustomValidity(field.value.trim().startsWith('jdbc:oracle:thin:@//')?'':t('sourceJdbcInvalid'));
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
   const names=type==='POSTGRESQL'?f.pgSchemas:f.sourceDatabase,parts=names.value.split(',').map(name=>name.trim());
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
   if(type==='POSTGRESQL'){
    f.pgUrl.setCustomValidity(f.pgUrl.value.trim().startsWith('jdbc:postgresql://')?'':t('sourceJdbcInvalid'));
    const [lsn,slot,system,timeline]=[f.pgStartLsn,f.pgStartSlot,f.pgStartSystemId,f.pgStartTimeline].map(field=>field.value.trim());
    const valid=[lsn,slot,system,timeline].every(value=>!value)
     ||/^[0-9a-f]{1,8}\/[0-9a-f]{1,8}$/i.test(lsn)&&/^[a-z0-9_]{1,63}$/.test(slot)
      &&/^[1-9][0-9]{0,19}$/.test(system)&&/^[1-9][0-9]{0,9}$/.test(timeline);
    f.pgStartLsn.setCustomValidity(valid?'':t('POSTGRESQL_HISTORICAL_START_SCOPE_INVALID'));
   }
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
    text('p',t(sub.progressSemantics==='SQL_COMMITTED'?'contiguousAppliedSequence':'contiguousDeliveredSequence')+': '+sub.contiguousDeliveredSequence),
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
$('create-form').elements.sourceScope.onchange=()=>window.RivomeshConnections?.syncWizard();
$('create-form').elements.kafkaSourceSecurity.onchange=()=>kafkaSourceCredentials($('create-form').elements);
$('create-form').elements.mysqlTopology.onchange=()=>{sourceMode();window.RivomeshConnections?.syncWizard();};
for(const name of ['sourceDatabase','pgSchemas','pgUrl','pgStartLsn','oracleTables','oracleRootUrl','oraclePdbUrl','sqlServerTables','sqlServerFence','sqlServerUrl'])
 $('create-form').elements[name].oninput=e=>e.target.setCustomValidity('');


Object.assign(messages.zh,{targetInstances:'目标实例',journalUsageHelp:'逻辑负载包含日志、快照、无主键身份和标准化预留；物理磁盘、索引及 WAL 空间另外计算。',DDL_PLAN_REQUIRED:'源端遇到 DDL，需要结构演进计划；普通恢复不会跳过它。',DESTINATION_ALREADY_OWNED:'目标表已被其他任务或目标订阅占用。请检查地址别名和映射，先完成迁移计划。',TARGET_TABLE_MISSING_REBUILD_REQUIRED:'已同步目标表丢失，需要重建计划，不能从旧断点自动建空表继续。',TARGET_SNAPSHOT_INCOMPLETE:'目标全量尚未完成。',INDEX_CONVERSION_REQUIRES_PLAN:'该索引需要单独转换计划，未静默省略。'});
Object.assign(messages.en,{targetInstances:'Target instances',journalUsageHelp:'Logical payload includes events, snapshots, keyless identities and normalization reservations. Physical disk, indexes and WAL need additional space.',DDL_PLAN_REQUIRED:'Source DDL needs a schema-evolution plan; ordinary resume does not skip it.',DESTINATION_ALREADY_OWNED:'Another pipeline/subscription owns this target table. Check URL aliases/mappings and create a migration plan.',TARGET_TABLE_MISSING_REBUILD_REQUIRED:'An initialized target table is missing. A rebuild plan is required; resuming into an empty replacement is unsafe.',TARGET_SNAPSHOT_INCOMPLETE:'The target snapshot is not complete.',INDEX_CONVERSION_REQUIRES_PLAN:'This index needs a conversion plan; it was not silently omitted.'});
Object.assign(messages.zh,{TARGET_SNAPSHOT:'目标全量投递中',sourceSnapshotRows:'源快照行数',snapshotAcknowledged:'已确认源快照',sourceSnapshotHelp:'这里显示源快照准备进度；各目标的全量确认另列。消息确认不代表下游消费完成。',TRANSACTION_EXCEEDS_JOURNAL_QUOTA:'单个事务及标准化空间超过日志配额。停止 Worker、扩容并重载配置后，按当前错误版本恢复。源断点未跳过。',JOURNAL_WORKSPACE_REQUIRES_QUOTA_PLAN:'快照、身份或旧日志的标准化空间不足，需要扩容计划。不要删除日志或快照分片。',BROKER_IDENTITY_CHANGED:'连接到了不同的 Broker 集群，不能沿用原断点。请恢复正确入口或制定重建计划。',KAFKA_AUTO_CREATION_MUST_BE_DISABLED:'请在全部 Kafka Broker 关闭自动建 Topic，并允许读取该配置；服务仍可显式首次创建。'});
Object.assign(messages.en,{TARGET_SNAPSHOT:'Delivering snapshots',sourceSnapshotRows:'Source snapshot rows',snapshotAcknowledged:'Source snapshots confirmed',sourceSnapshotHelp:'This shows source snapshot preparation. Each destination reports its own confirmations; message confirmation is not consumer completion.',TRANSACTION_EXCEEDS_JOURNAL_QUOTA:'One transaction and its workspace exceed the journal quota. Stop workers, expand/reload configuration, and resume the current error generation. The source position was not skipped.',JOURNAL_WORKSPACE_REQUIRES_QUOTA_PLAN:'Snapshot, identity or old-log normalization needs a capacity plan. Do not delete journal/snapshot parts.',BROKER_IDENTITY_CHANGED:'A different broker cluster was reached. Restore the correct endpoint or create a rebuild plan before reusing checkpoints.',KAFKA_AUTO_CREATION_MUST_BE_DISABLED:'Disable automatic topic creation on every Kafka broker and allow reading that configuration. Explicit first-time creation remains available.'});
$('task-filter').addEventListener('submit',event=>{
 event.preventDefault();
 const fields=event.currentTarget.elements;
 applyTaskFilters({ownerNodeId:fields.ownerNodeId.value.trim(),taskId:fields.taskId.value.trim()});
});
$('clear-task-filter').onclick=()=>{
 if(taskLoading)return;
 $('task-filter').reset();applyTaskFilters({});
};
$('nodes-nav').onclick=()=>{if(!can('ACCOUNT_ADMIN'))return;view('nodes');loadNodes();};$('nodes-reload').onclick=()=>{loadNodes('');window.RivomeshVoters?.load();};$('nodes-next').onclick=()=>{if(nodePage?.next)loadNodes(nodePage.next);};$('tasks-nav').onclick=()=>view('tasks');$('connections-nav').onclick=()=>{if(can('ACCOUNT_ADMIN')||session?.connectionStatusAvailable)view('connections');};$('adapters-nav').onclick=()=>view('adapters');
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
translate();
restoreSession();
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

window.RivomeshConfiguration={api,can,t,explain,notify,refresh,requestId,render,renderMappingPreview,renderTaskPlan,layoutDialog,showManagedDialog,openSqlWorkspace:()=>{if(can('ACCOUNT_ADMIN')&&session?.sqlWorkspaceAvailable)view('query-workspace');},session:()=>session,reviewEvidence:(task,id)=>openFailureEvidence(task,id),tasks:()=>latest.tasks.map(task=>task.id),credential:signIn,passwordCredential:signInPassword,register:(zh,en)=>{Object.assign(messages.zh,zh);Object.assign(messages.en,en);},task:id=>latest.tasks.find(task=>task.id===id)};

Object.assign(messages.zh,{taskScope:"限定任务数",TASK_NOT_FOUND:"任务不存在或当前账号无权访问。"});
Object.assign(messages.en,{taskScope:"Granted tasks",TASK_NOT_FOUND:"Task unavailable or not granted to this account."});

Object.assign(messages.zh,{noGrantedTasks:"暂无可见任务",noGrantedTasksHelp:"当前账号没有已加载的授权任务。管理员可配置任务授权并加载对应任务。"});
Object.assign(messages.en,{noGrantedTasks:"No granted pipelines",noGrantedTasksHelp:"This account has no loaded pipelines within its grants. An administrator can assign and load the required tasks."});

Object.assign(messages.zh,{dorisLoadUrl:"Stream Load HTTP 地址",dorisRedirectOrigins:"允许重定向的 HTTP 源地址（逗号分隔，可空）",dorisReplicas:"Doris 数据副本数",dorisBuckets:"每表分桶数",dorisIndexes:"次级索引策略",dorisHelp:"Doris 使用 Unique Key/MoW、源事件版本号及删除标记，事务可能分批可见。JSON/日期时间保留文本，二进制为base64；业务 UNIQUE/GSI 转为非唯一倒排索引，检查结果列出限制。仅同步服务写入；首批元数据身份校验需要 Doris ADMIN 权限。HTTP地址可直接使用BE，FE重定向需显式允许目标地址。默认3副本，单BE测试必须显式选择1。",DORIS_CONNECTION_RETRY:"Doris HTTP连接暂时中断，断点保留并自动重试。",DORIS_SQL_CONNECTION_RETRY:"Doris SQL入口暂不可用，正在重试。",DORIS_CONFIRMED_HISTORY_MISSING_REBUILD_REQUIRED:"Doris确认回执缺失，可能恢复了旧备份；需核验后制定重建计划。",DORIS_INDEX_CONVERSION_REQUIRES_PLAN:"Doris索引转换需要计划，请查看检查结果中的dorisIndexPlans。",DORIS_RESOURCE_ID_CHANGED:"Doris对象身份改变，不能复用原断点。",DORIS_REDIRECT_REJECTED:"Doris HTTP重定向目标未获允许，请核对同一集群的BE地址。"});
Object.assign(messages.en,{dorisLoadUrl:"Stream Load HTTP origin",dorisRedirectOrigins:"Allowed redirect origins (comma-separated, optional)",dorisReplicas:"Doris data replicas",dorisBuckets:"Buckets per table",dorisIndexes:"Secondary index policy",dorisHelp:"Doris uses Unique Key/MoW, event versions and retained tombstones; transactions can appear in separate batches. JSON/temporal values remain text and binary is base64. Business UNIQUE/GSI become nonunique inverted indexes; check results list limits. Only the sync service writes. Initial identity verification requires Doris ADMIN. Use BE HTTP directly, or explicitly allow FE redirect origins. Default3 replicas; a one-BE test must select1.",DORIS_CONNECTION_RETRY:"Doris HTTP connection was interrupted; retrying with retained checkpoints.",DORIS_SQL_CONNECTION_RETRY:"Doris SQL entry point is temporarily unavailable; retrying.",DORIS_CONFIRMED_HISTORY_MISSING_REBUILD_REQUIRED:"A confirmed Doris receipt is missing, possibly after an older backup. Verify history and plan a rebuild.",DORIS_INDEX_CONVERSION_REQUIRES_PLAN:"A Doris index needs a conversion plan; review dorisIndexPlans in check results.",DORIS_RESOURCE_ID_CHANGED:"Doris object identity changed; the previous checkpoint cannot be reused.",DORIS_REDIRECT_REJECTED:"Doris redirected to an unapproved origin. Verify BE addresses in the same cluster."});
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

Object.assign(messages.zh,{safeCoveredSequence:'安全覆盖序号（含显式跳过）',contiguousAppliedSequence:'连续已应用序号（遇跳过停止）',contiguousDeliveredSequence:'连续未跳过投递序号',firstSkippedSequence:'首次显式跳过序号',progress_SQL_COMMITTED:'SQL目标已提交；共同点核验不会改写原事务为已应用。',progress_BROKER_ACCEPTED:'Broker已确认接收，不代表下游消费者已完成处理。',progress_MATERIALIZER_ACKNOWLEDGED:'物化协议已确认，不代表所有副本已对外可见。'});
Object.assign(messages.en,{safeCoveredSequence:'Safe coverage (includes explicit skips)',contiguousAppliedSequence:'Contiguous applied sequence (stops before a skip)',contiguousDeliveredSequence:'Contiguous delivery without skips',firstSkippedSequence:'First explicitly skipped sequence',progress_SQL_COMMITTED:'SQL destination committed;common-cut verification does not relabel the original transaction as applied.',progress_BROKER_ACCEPTED:'Broker acknowledged receipt,not downstream consumer completion.',progress_MATERIALIZER_ACKNOWLEDGED:'Materialization protocol acknowledged,not proof of visibility on every replica.'});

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

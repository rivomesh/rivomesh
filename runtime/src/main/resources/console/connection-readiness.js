(()=>{
'use strict';
const bridge=window.RivomeshConfiguration,t=bridge.t;
const items={
 LOGIN:['登录','Sign-in','请连接管理员核对连接地址、数据库账号和凭据，在「连接」编辑后重新检查。','Ask the connection administrator to verify the endpoint, database account and credential, then edit the saved connection and rerun the check.'],
 CONNECTION_PRODUCT_PROFILE:['数据库产品','Database product','请连接管理员对照配置选择的数据库产品和实例实际引擎。可用同一个账号执行下方 SQL 确认。','Ask the connection administrator to compare the configured product with the actual engine. Run the SQL below with the same account to verify.'],
 POLARDB_PRIMARY:['PolarDB 可写主节点','PolarDB writable primary','请改用 PolarDB 控制台的主地址。查询结果应为 0。','Use the primary endpoint from the PolarDB console. The query should return 0.'],
 POSTGRESQL_JOURNAL_PROFILE:['PostgreSQL 日志主库与表布局','PostgreSQL journal primary and table layout','连接 PostgreSQL 主库，并核对日志 Schema 和历史表名迁移状态。','Connect to the PostgreSQL primary and verify the journal schema and legacy table-name migration status.'],
 POSTGRESQL_JOURNAL_DATABASE:['日志 Schema 可见性','Journal schema visibility','核对日志 Schema 名称及账号权限。','Verify the journal schema name and the account permissions.'],
 POSTGRESQL_JOURNAL_WRITE:['日志表写入和事务锁','Journal writes and transaction locks','任务首次打开日志库时验证写入和事务锁。','The task checks writes and transaction locks when it first opens its journal.'],
 POLARDB_JOURNAL_DATABASE:['日志数据库可见性','Journal database visibility','请核对日志库名与账号的可见权限。新日志库可先由 DBA 创建。','Check the journal database name and account visibility. The DBA can pre-create a new journal database.'],
 OCEANBASE_JOURNAL_DATABASE:['日志数据库可见性','Journal database visibility','请核对日志库名与账号的可见权限。新日志库可先由 DBA 创建。','Check the journal database name and account visibility. The DBA can pre-create a new journal database.'],
 GBASE_8C_JOURNAL_DATABASE:['日志 Schema 可见性','Journal schema visibility','请核对日志库名与账号的可见权限。新日志库可先由 DBA 创建。','Check the journal database name and account visibility. The DBA can pre-create a new journal database.'],
 CLOUDBERRY_JOURNAL_DATABASE:['日志 Schema 可见性','Journal schema visibility','请核对日志库名与账号的可见权限。新日志库可先由 DBA 创建。','Check the journal database name and account visibility. The DBA can pre-create a new journal database.'],
 GREENPLUM_JOURNAL_DATABASE:['日志 Schema 可见性','Journal schema visibility','请核对日志库名与账号的可见权限。新日志库可先由 DBA 创建。','Check the journal database name and account visibility. The DBA can pre-create a new journal database.'],
 POLARDB_JOURNAL_WRITE:['日志表写入和事务锁','Journal writes and transaction locks','此项由任务实际打开日志时验证。','The pipeline verifies this when opening its journal.'],
 OCEANBASE_JOURNAL_WRITE:['日志表写入和事务锁','Journal writes and transaction locks','此项由任务实际打开日志时验证。','The pipeline verifies this when opening its journal.'],
 GBASE_8C_JOURNAL_WRITE:['日志表写入和事务锁','Journal writes and transaction locks','此项由任务实际打开日志时验证。','The pipeline verifies this when opening its journal.'],
 CLOUDBERRY_JOURNAL_WRITE:['日志表写入和事务锁','Journal writes and transaction locks','此项由任务实际打开日志时验证。','The pipeline verifies this when opening its journal.'],
 GREENPLUM_JOURNAL_WRITE:['日志表写入和事务锁','Journal writes and transaction locks','此项由任务实际打开日志时验证。','The pipeline verifies this when opening its journal.'],
 GAUSSDB_TOPOLOGY:['GaussDB 实例拓扑','GaussDB instance topology','请 GaussDB DBA 确认实例是集中式还是分布式。分布式实例请提供可读取节点目录的协调节点地址。集中式实例请核对当前账号可读取节点目录和系统参数。','Ask the GaussDB DBA to confirm the deployment type. For a distributed instance, use a coordinator that can read the node catalog. For a centralized instance, check access to the node catalog and server settings.'],
 GAUSSDB_CENTRALIZED_WAL:['集中式 GaussDB 逻辑 WAL','Centralized GaussDB logical WAL'],
 GAUSSDB_CENTRALIZED_SLOTS:['当前库逻辑复制槽','Current-database logical slots'],
 CONNECTION_DATABASE:['数据库范围','Database scope','请连接管理员核对 JDBC 地址中的目标库名或 Oracle 服务，并与此连接的源或目标配置保持一致。','Ask the connection administrator to match the database name or Oracle service in the JDBC endpoint to the source or destination settings.'],
 SOURCE_READ:['源表读取','Source table reads','在数据流中选择源表后验证读取权限。','Check read access after choosing the source tables in a data flow.'],
 SOURCE_CDC:['读取增量日志','Change capture','选择源表和增量方式后，在同步任务中验证实际采集。','Select the source tables and incremental mode, then verify capture in the synchronization task.'],
 GAUSSDB_SOURCE_MODE:['GaussDB 源端全量模式','GaussDB source snapshot mode','已验证的 GaussDB 开发版源端支持仅全量。请在同步任务中选择源表并验证读取权限。','The validated GaussDB Developer source supports snapshots. Select the source tables in a synchronization task and verify read access.'],
 GAUSSDB_DATA_NODE:['GaussDB 数据节点（DN）','GaussDB data node (DN)'],
 GAUSSDB_DN_WAL:['DN 逻辑 WAL','Data node logical WAL'],
 GAUSSDB_DN_SLOTS:['DN 当前库的逻辑复制槽','Data node logical slots for the current database'],
 GAUSSDB_COORDINATOR:['GaussDB 分布式拓扑','GaussDB distributed topology'],
 GAUSSDB_COORDINATOR_WAL:['CN 逻辑 WAL','Coordinator logical WAL'],
 GAUSSDB_CAPTURE_ROLE:['源端复制权限','Source replication privileges'],
 GAUSSDB_COORDINATOR_SLOTS:['CN 可见的当前库逻辑复制槽','Current-database logical slots visible on the coordinator'],
 OPENGAUSS_PRIMARY:['openGauss 主库','openGauss primary'],
 OPENGAUSS_PG_COMPATIBILITY:['openGauss PG 兼容模式','openGauss PG compatibility'],
 OPENGAUSS_UTF8:['openGauss 数据库编码','openGauss database encoding'],
 OPENGAUSS_LOGICAL_WAL:['openGauss WAL 级别','openGauss WAL level'],
 OPENGAUSS_SUBSCRIPTION:['openGauss 逻辑订阅开关','openGauss logical subscription setting'],
 OPENGAUSS_LOGICAL_SETTINGS:['openGauss 逻辑采集设置','openGauss logical capture settings'],
 MYSQL_BINARY_LOG:['MySQL binlog','MySQL binlog','核对 MySQL 的 binlog 开关。','Check whether binary logging is enabled.'],
 MYSQL_ROW_FORMAT:['MySQL 行日志格式','MySQL row logging','将 binlog_format 配置为 ROW。','Set binlog_format to ROW.'],
 MYSQL_FULL_ROW_IMAGE:['MySQL 完整行镜像','MySQL full row image','将 binlog_row_image 配置为 FULL。','Set binlog_row_image to FULL.'],
 MYSQL_GTID:['MySQL GTID','MySQL GTID','核对 GTID 与一致性配置。','Check GTID mode and GTID consistency.'],
 POSTGRESQL_LOGICAL_WAL:['PostgreSQL 逻辑 WAL','PostgreSQL logical WAL','将 wal_level 配置为 logical。','Set wal_level to logical.'],
 POSTGRESQL_PRIMARY:['PostgreSQL 主库','PostgreSQL primary','连接当前主库。','Connect to the current primary.'],
 POSTGRESQL_REPLICATION_ROLE:['PostgreSQL 复制权限','PostgreSQL replication privilege','核对采集账号是否具备 REPLICATION 权限。','Check the capture account’s REPLICATION privilege.'],
 POSTGRESQL_SOURCE_VERSION:['PostgreSQL 源端版本','PostgreSQL source version','核对兼容性矩阵中的源端版本。','Check the source version against the compatibility matrix.'],
 POSTGRESQL_UTF8:['PostgreSQL 数据库编码','PostgreSQL database encoding','选择 UTF8 编码的数据库。','Select a UTF8 database.'],
 ORACLE_CDB_ROOT:['Oracle 根容器','Oracle root container','LogMiner 检查使用根库连接，PDB 连接用于读取业务表。','Use the root connection for LogMiner checks and the PDB connection for business tables.'],
 ORACLE_ARCHIVELOG_PRIMARY:['Oracle 主库归档','Oracle primary archive logging','核对主库角色、打开方式和 ARCHIVELOG 模式。','Check the primary role, open mode and ARCHIVELOG mode.'],
 ORACLE_FORCE_SUPPLEMENTAL_LOGGING:['Oracle 强制和补充日志','Oracle force and supplemental logging','核对强制日志和补充日志配置。','Check force logging and supplemental logging.'],
 ORACLE_LOGMINER_PRIVILEGE:['Oracle LogMiner 权限','Oracle LogMiner privilege','核对采集账号的 LOGMINING 权限。','Check LOGMINING for the capture account.'],
 ORACLE_LOGMINER_METADATA:['Oracle LogMiner 接口','Oracle LogMiner interface','核对采集账号能否看到 LogMiner 接口。','Check visibility of the LogMiner interface for the capture account.'],
 ORACLE_ARCHIVE_METADATA:['Oracle 归档日志可见性','Oracle archive visibility','核对归档日志保留和目录权限。','Check archive retention and catalog access.'],
 SQLSERVER_DATABASE_CDC:['SQL Server 数据库 CDC','SQL Server database CDC','检查选定数据库是否启用 CDC。','Check whether CDC is enabled for the selected database.'],
 SQLSERVER_SNAPSHOT_ISOLATION:['SQL Server 快照隔离','SQL Server snapshot isolation','检查选定数据库的快照隔离配置。','Check snapshot isolation for the selected database.'],
 SQLSERVER_WRITABLE_DATABASE:['SQL Server 读写状态','SQL Server read/write status','检查选定的数据库是否可读写。','Check that the selected database is read/write.'],
 DESTINATION_CATALOG:['目标端目录','Destination catalog','核对写入账号的数据库目录访问权限。','Check catalog access for the writer account.'],
 DESTINATION_BUSINESS_SCHEMA:['目标业务 schema','Destination business schema','在连接中填写业务 schema，并检查写入账号的权限。','Set the business schema on the connection and check the writer account’s privileges.'],
 DESTINATION_MANAGED_SCHEMA:['目标管理 schema','Destination management schema','在连接中填写管理 schema，并检查写入账号的权限。','Set the management schema on the connection and check the writer account’s privileges.'],
 DESTINATION_DDL:['目标建表权限','Destination DDL','在选定目标对象后验证建表权限。','Check DDL privileges against the selected destination objects.'],
 DESTINATION_WRITE:['目标写入权限','Destination writes','在选定目标对象后验证写入权限。','Check write privileges for the selected destination objects.'],
 DESTINATION_RECEIPT:['目标回执权限','Destination receipts','按管理 schema 检查回执表的权限。','Check receipt-table privileges in the management schema.']
};
const fixes={
 GAUSSDB_COORDINATOR_WAL:['请 GaussDB DBA 在实际解码节点核对 WAL 级别、复制槽容量和发送进程容量，再按实例版本的流程修正缺失参数。','Ask the GaussDB DBA to check the WAL level, replication slot capacity and sender capacity on the decoding nodes. Follow the instance version’s procedure for changes.'],
 GAUSSDB_CAPTURE_ROLE:['请 GaussDB DBA 为任务准备具备 REPLICATION 或等效权限的专用采集账号。更新连接的源端凭据后重新检查，确认 can_create_slot 为 true。分布式 CN 还需单独核对各主 DN 的槽位访问权限。','Ask the GaussDB DBA for a dedicated account with REPLICATION or equivalent privileges. Update the source credential and rerun the check for can_create_slot=true. For a distributed coordinator, verify access to slots on each primary DN separately.',
  null, 'ALTER USER rivomesh_capture WITH REPLICATION;'],
 GAUSSDB_COORDINATOR_SLOTS:['请 GaussDB DBA 核对解码节点上的槽目录可见性。','Ask the GaussDB DBA to check slot catalog visibility on the decoding nodes.'],
 OPENGAUSS_PRIMARY:['请数据库管理员确认当前主库地址，由连接管理员更新 RivoMesh 连接。查询结果应为 false。','Ask the DBA for the current primary address. The connection administrator can then update the RivoMesh connection. Expect false.',
  'SELECT pg_catalog.pg_is_in_recovery();'],
 OPENGAUSS_PG_COMPATIBILITY:['请数据库管理员确认业务表所在库的兼容模式。如果已有业务库是 A 或 B 模式，需要先把业务结构和数据迁到 PG 兼容库，再在 RivoMesh 更新数据库名。下方是新建空库的示例。','Ask the DBA to check the compatibility of the database containing the business tables. If it uses A or B mode, migrate the schema and data to a PG-compatible database before updating the RivoMesh connection. The example creates an empty database.',
  'SHOW sql_compatibility;', "CREATE DATABASE business_pg ENCODING 'UTF8' DBCOMPATIBILITY 'PG';"],
 OPENGAUSS_UTF8:['请数据库管理员核对业务库编码。如需换成 UTF8，请先安排迁移，再更新 RivoMesh 连接。','Ask the DBA to check the database encoding and plan a migration to UTF8 if needed. Update the RivoMesh connection afterward.',
  'SHOW server_encoding;'],
 OPENGAUSS_LOGICAL_WAL:['请数据库运维在实例参数或 postgresql.conf 中修改 WAL 级别，安排数据库重启。重启后核对生效值。','Ask database operations to set the WAL level in the instance parameters or postgresql.conf and schedule a database restart. Verify the active setting after restart.',
  'SHOW wal_level;', 'wal_level = logical'],
 OPENGAUSS_SUBSCRIPTION:['请数据库运维在实例参数或 postgresql.conf 中打开逻辑订阅，安排数据库重启。Docker 部署请同时更新持久化部署配置。重启后核对生效值。','Ask database operations to enable logical subscriptions in the instance parameters or postgresql.conf and schedule a database restart. Also update persistent Docker deployment configuration. Verify the active setting after restart.',
  'SHOW enable_subscription;', 'enable_subscription = on'],
 OPENGAUSS_LOGICAL_SETTINGS:['请数据库管理员在主库核对五项条件。查询结果依次应为 false、PG、UTF8、logical、on。WAL 和订阅设置变更后需要重启。','Ask the DBA to check the five conditions on the primary. Expect false, PG, UTF8, logical and on, in that order. Changes to WAL and subscription settings require a restart.',
  "SELECT pg_is_in_recovery(), current_setting('sql_compatibility'),\n       current_setting('server_encoding'), current_setting('wal_level'),\n       current_setting('enable_subscription');", 'wal_level = logical\nenable_subscription = on'],
 MYSQL_BINARY_LOG:['请数据库运维在实例参数中开启 log_bin，安排重启并检查生效值。','Ask database operations to enable log_bin in the instance configuration, schedule a restart and verify the setting.',
  'SELECT @@GLOBAL.log_bin;'],
 MYSQL_ROW_FORMAT:['请数据库管理员把实例参数 binlog_format 设为 ROW，并核对业务写入会话的设置。','Ask the DBA to set binlog_format to ROW and verify the setting in business writer sessions.',
  'SELECT @@GLOBAL.binlog_format, @@SESSION.binlog_format;'],
 MYSQL_FULL_ROW_IMAGE:['请数据库管理员把实例参数 binlog_row_image 设为 FULL，并核对业务写入会话的设置。','Ask the DBA to set binlog_row_image to FULL and verify the setting in business writer sessions.',
  'SELECT @@GLOBAL.binlog_row_image, @@SESSION.binlog_row_image;'],
 MYSQL_GTID:['请数据库管理员核对复制拓扑，按 MySQL 版本的迁移步骤把 GTID 和一致性设置切换到 ON。','Ask the DBA to review the replication topology and follow the MySQL version’s procedure to enable GTID mode and consistency.',
  'SELECT @@GLOBAL.gtid_mode, @@GLOBAL.enforce_gtid_consistency;'],
 POSTGRESQL_LOGICAL_WAL:['请数据库运维修改实例参数或 postgresql.conf，安排数据库重启后核对生效值。','Ask database operations to update the instance parameters or postgresql.conf, schedule a restart and verify the active setting.',
  'SHOW wal_level;', 'wal_level = logical'],
 POSTGRESQL_PRIMARY:['请数据库管理员确认当前主库地址，由连接管理员更新 RivoMesh 连接。查询结果应为 false。','Ask the DBA for the current primary address and update the RivoMesh connection. Expect false.',
  'SELECT pg_catalog.pg_is_in_recovery();'],
 POSTGRESQL_REPLICATION_ROLE:['请数据库管理员核对专用采集账号的复制权限。授权前将示例账号替换为实际账号。','Ask the DBA to review replication permissions for the dedicated capture role. Replace the example role before granting access.',
  'SELECT rolreplication FROM pg_roles WHERE rolname = SESSION_USER;', 'ALTER ROLE rivomesh_capture WITH REPLICATION;'],
 ORACLE_CDB_ROOT:['请 Oracle DBA 提供 CDB 根服务名。连接管理员用根服务读取归档，业务表使用 PDB 服务。','Ask the Oracle DBA for the CDB root service. Use the root service for archive reads and the PDB service for business tables.',
  "SELECT SYS_CONTEXT('USERENV','CON_NAME') FROM SYS.DUAL;"],
 ORACLE_ARCHIVELOG_PRIMARY:['请 Oracle DBA 核对数据库角色、读写状态和归档模式。启用 ARCHIVELOG 涉及挂载和重新打开数据库，请安排维护窗口。','Ask the Oracle DBA to check the database role, read/write state and archive mode. Enabling ARCHIVELOG requires mounting and reopening the database in a maintenance window.',
  'SELECT log_mode, database_role, open_mode FROM v$database;'],
 ORACLE_FORCE_SUPPLEMENTAL_LOGGING:['请 Oracle DBA 从 CDB 根库核对强制日志和最小补充日志，在确认日志容量后启用缺失项。表级日志在同步任务中验证。','Ask the Oracle DBA to check force and minimum supplemental logging from the CDB root and enable missing options after reviewing log capacity. Verify table-level logging in the synchronization task.',
  'SELECT force_logging, supplemental_log_data_min FROM v$database;', 'ALTER DATABASE FORCE LOGGING;\nALTER DATABASE ADD SUPPLEMENTAL LOG DATA;'],
 ORACLE_LOGMINER_PRIVILEGE:['请 Oracle DBA 核对专用通用账号的 LOGMINING 权限。授权前将示例账号替换为实际账号，并核对容器范围。','Ask the Oracle DBA to check LOGMINING for the dedicated common account. Replace the example account and verify the container scope before granting access.',
  "SELECT privilege FROM session_privs WHERE privilege = 'LOGMINING';", 'GRANT LOGMINING TO C##RIVOMESH_CAPTURE CONTAINER=ALL;'],
 SQLSERVER_DATABASE_CDC:['请 SQL Server DBA 在选定业务库内启用 CDC，再在同步任务中检查表级 CDC 和采集作业。','Ask the SQL Server DBA to enable CDC in the selected business database, then verify table CDC and the capture job in the synchronization task.',
  'SELECT is_cdc_enabled FROM sys.databases WHERE database_id = DB_ID();', 'EXEC sys.sp_cdc_enable_db;'],
 SQLSERVER_SNAPSHOT_ISOLATION:['请 SQL Server DBA 核对行版本存储容量，再为业务库启用快照隔离。执行前请替换示例数据库名。','Ask the SQL Server DBA to review version store capacity before enabling snapshot isolation. Replace the example database name before execution.',
  'SELECT snapshot_isolation_state_desc FROM sys.databases WHERE database_id = DB_ID();', 'ALTER DATABASE [business] SET ALLOW_SNAPSHOT_ISOLATION ON;'],
 SQLSERVER_WRITABLE_DATABASE:['请数据库管理员确认当前可写业务库，由连接管理员更新 RivoMesh 地址。','Ask the DBA for the current writable business database and update the RivoMesh endpoint.',
  "SELECT DATABASEPROPERTYEX(DB_NAME(), 'Updateability');"]
};
fixes.GAUSSDB_DN_WAL=fixes.GAUSSDB_COORDINATOR_WAL;
fixes.GAUSSDB_DN_SLOTS=fixes.GAUSSDB_COORDINATOR_SLOTS;
fixes.GAUSSDB_CENTRALIZED_WAL=fixes.GAUSSDB_COORDINATOR_WAL;
fixes.GAUSSDB_CENTRALIZED_SLOTS=fixes.GAUSSDB_COORDINATOR_SLOTS;
const zh={
 connectionCheckJdbcSnapshotOnly:'此源支持仅全量。创建同步任务时，将所有目标的同步模式设为「仅全量」，再选择并检查源表。',
 connectionCheckGaussCentralized:'已识别为集中式 GaussDB。',
 connectionCheckGaussCentralizedSnapshot:'已确认源端支持仅全量。选择源表后，可在任务中检查读取权限与表结构。',
 connectionCheckGaussCentralizedSnapshotUnsupported:'请 GaussDB DBA 核对内核版本、B 兼容模式、UTF8 编码和主库入口。集中式全量当前支持 505.2.1.SPC0800 的 B/UTF8 主库。',
 connectionCheckGaussCentralizedCapture:'本次只读取 WAL、账号和槽目录配置。尚未验证集中式实例的实际解码与断点恢复。',
 connectionCheckGaussTopologyPending:'请先核对实例拓扑，再验证实际采集。',
 connectionCheckExpectedProduct:'配置的产品',
 connectionCheckSource:'检查源端条件',connectionCheckSink:'检查目标端条件',connectionCheckJournal:'检查日志库条件',
 connectionCheckDetail_serverVersion:'内核版本',
 connectionCheckHelp:'检查只读取连接和数据库配置。未执行的步骤会单独标记。',
 connectionCheck_VERIFIED:'已验证',connectionCheck_FAILED:'未通过',connectionCheck_UNKNOWN:'无法确认',connectionCheck_NOT_CHECKED:'未执行',
 connectionCheckHow:'处理方法',connectionCheckVerify:'验证 SQL',connectionCheckChange:'修改示例（由管理员执行）',
 connectionCheckRetry:'重新检查',connectionCheckAfterFailures:'处理上方未通过的检查项，重新检查后，再在同步任务中验证增量采集。',
 connectionCheckNeedAccess:'请数据库管理员使用此连接的账号执行下方验证 SQL，核对读取系统参数或目录所需权限。',
 connectionCheckNeedReachability:'请 RivoMesh 运维在显示的执行节点核对到数据库的网络、连接超时和数据库响应后重试。',
 connectionCheckNeedDriver:'请 RivoMesh 运维在显示的执行节点安装本产品的 JDBC 驱动，重启 RivoMesh 节点后重试。',
 connectionCheckGaussDistributedSource:'请让 GaussDB DBA 确认连接拓扑。通过 CN 浏览库表或运行仅全量。要试用集群增量，请使用受支持的 GTM-lite CN 和专用 CSN 槽。',
 connectionCheckGaussSnapshotSupported:'此协调节点支持仅全量模式。选定源表后可在同步任务中检查表结构和读权限。',
 connectionCheckGaussCapturePending:'集群增量请在 CN 连接上试用 CSN 流。请让 DBA 准备专用 CSN 槽、复制端口和读取主 DN 槽位所需的权限，再在任务中预检。',
 connectionCheckGaussDnCapturePending:'选择「仅增量 · 分布式直连 DN（实验）」并填写该主 DN 的独占逻辑槽和原始 LSN，再在任务中预检。',
 connectionCheckGaussSlotScope:'该数量仅来自当前 CN。DN 上是否有可用槽需另行核实。',
 connectionCheckExecutedSql:'本次执行的只读 SQL',
 connectionCheckReadOnlySql:'只读验证 SQL',
 connectionCheckNoQueryResult:'未取得查询结果。',
 connectionCheckSqlResult:'查询结果',
 connectionCheckDetail_kernel:'内核',
 connectionCheckDetail_coordinators:'CN',
 connectionCheckDetail_dataNodes:'DN',
 connectionCheckDetail_dataNode:'节点名',
 connectionCheckDetail_walLevel:'wal_level',
 connectionCheckDetail_roleReplication:'rolreplication',
 connectionCheckDetail_canCreateSlot:'建槽权限',
 connectionCheckDetail_slots:'复制槽上限',
 connectionCheckDetail_senders:'WAL 发送进程上限',
 connectionCheckDetail_logicalSlots:'可见槽数',
 connectionCheckNeedTls:'请连接管理员和数据库管理员核对 TLS 模式、连接地址、证书链和服务名。',
 CONNECTION_ROLE_PROFILE_UNAVAILABLE:'此产品暂无对应的权限检查。'
};
const en={
 connectionCheckJdbcSnapshotOnly:'Set every destination to Snapshot only, then select and check the source tables.',
 connectionCheckGaussCentralized:'Identified as centralized GaussDB.',
 connectionCheckGaussCentralizedSnapshot:'Snapshot-only synchronization is available. In the task, select the source tables and check read permissions and table structure.',
 connectionCheckGaussCentralizedSnapshotUnsupported:'Ask the GaussDB DBA to verify the kernel, B compatibility mode, UTF8 and primary endpoint. Centralized snapshots support a 505.2.1.SPC0800 B/UTF8 primary.',
 connectionCheckGaussCentralizedCapture:'This check reads WAL, account and slot settings. Decoding and checkpoint recovery on this centralized instance have not been verified.',
 connectionCheckGaussTopologyPending:'Confirm the deployment type before verifying capture.',
 connectionCheckExpectedProduct:'Configured product',
 connectionCheckSource:'Check source readiness',connectionCheckSink:'Check destination readiness',connectionCheckJournal:'Check journal database readiness',
 connectionCheckDetail_serverVersion:'Kernel version',
 connectionCheckHelp:'This check reads connection and database settings. Steps that did not run are marked individually.',
 connectionCheck_VERIFIED:'Verified',connectionCheck_FAILED:'Failed',connectionCheck_UNKNOWN:'Unconfirmed',connectionCheck_NOT_CHECKED:'Not run',
 connectionCheckHow:'How to resolve',connectionCheckVerify:'Verification SQL',connectionCheckChange:'Example change for administrators',
 connectionCheckRetry:'Run checks again',connectionCheckAfterFailures:'Resolve the failed checks above, rerun them, then verify change capture in the synchronization task.',
 connectionCheckNeedAccess:'Ask the DBA to run the verification SQL below as the connection account and check its permissions to read system settings or catalogs.',
 connectionCheckNeedReachability:'Ask RivoMesh operations to check database reachability, timeouts and server response from the node shown, then retry.',
 connectionCheckNeedDriver:'Ask RivoMesh operations to install the product JDBC driver on the node shown, restart that RivoMesh node and retry.',
 connectionCheckGaussDistributedSource:'Ask the GaussDB DBA to confirm the topology. Use a coordinator to browse or run snapshot-only tasks. For experimental cluster-wide capture, use a supported GTM-lite coordinator with a dedicated CSN slot.',
 connectionCheckGaussSnapshotSupported:'This coordinator supports snapshot-only tasks. Check table structure and read privileges once the source tables are selected.',
 connectionCheckGaussCapturePending:'For experimental cluster-wide CDC, use the CN CSN stream. Ask the DBA for a dedicated CSN slot, replication port and permission to read the primary DN slot positions, then run the task check.',
 connectionCheckGaussDnCapturePending:'Select experimental direct-DN capture, enter the exclusive slot and original LSN for this primary DN, and run the task check.',
 connectionCheckGaussSlotScope:'This count comes from the current coordinator. Check the relevant data nodes for usable slots.',
 connectionCheckExecutedSql:'Read-only SQL run by this check',
 connectionCheckReadOnlySql:'Read-only verification SQL',
 connectionCheckNoQueryResult:'No query result was available.',
 connectionCheckSqlResult:'Query result',
 connectionCheckDetail_kernel:'Kernel',
 connectionCheckDetail_coordinators:'CNs',
 connectionCheckDetail_dataNodes:'DNs',
 connectionCheckDetail_dataNode:'Node name',
 connectionCheckDetail_walLevel:'wal_level',
 connectionCheckDetail_roleReplication:'rolreplication',
 connectionCheckDetail_canCreateSlot:'Slot creation privilege',
 connectionCheckDetail_slots:'Replication slot limit',
 connectionCheckDetail_senders:'WAL sender limit',
 connectionCheckDetail_logicalSlots:'Visible slots',
 connectionCheckNeedTls:'Ask the connection administrator and DBA to verify TLS mode, endpoint, certificate chain and service name.',
 CONNECTION_ROLE_PROFILE_UNAVAILABLE:'Readiness checks are unavailable for this product.'
};
for(const [id,[labelZh,labelEn,hintZh,hintEn]] of Object.entries(items)){
 zh['connectionCheck_'+id]=labelZh;en['connectionCheck_'+id]=labelEn;
 if(hintZh){zh['connectionHint_'+id]=hintZh;en['connectionHint_'+id]=hintEn;}
}
for(const [id,[fixZh,fixEn]] of Object.entries(fixes)){
 zh['connectionFix_'+id]=fixZh;en['connectionFix_'+id]=fixEn;
}
bridge.register(zh,en);
const evidenceHints={
 JDBC_SOURCE_SNAPSHOT_ONLY:'connectionCheckJdbcSnapshotOnly',
 METADATA_ACCESS_DENIED:'connectionCheckNeedAccess',
 METADATA_DEADLINE_EXCEEDED:'connectionCheckNeedReachability',
 METADATA_CONNECTION_UNAVAILABLE:'connectionCheckNeedReachability',
 CONNECTION_TIMEOUT:'connectionCheckNeedReachability',
 CONNECTION_NETWORK_UNAVAILABLE:'connectionCheckNeedReachability',
 CONNECTION_DRIVER_UNAVAILABLE:'connectionCheckNeedDriver',
 CONNECTION_TLS_REJECTED:'connectionCheckNeedTls',
 GAUSSDB_SOURCE_TOPOLOGY_UNQUALIFIED:'connectionCheckGaussDistributedSource',
 GAUSSDB_CENTRALIZED_OBSERVED:'connectionCheckGaussCentralized',
 GAUSSDB_CENTRALIZED_SNAPSHOT_SUPPORTED:'connectionCheckGaussCentralizedSnapshot',
 GAUSSDB_CENTRALIZED_SNAPSHOT_PROFILE_UNSUPPORTED:'connectionCheckGaussCentralizedSnapshotUnsupported',
 GAUSSDB_CENTRALIZED_CAPTURE_NOT_ATTEMPTED:'connectionCheckGaussCentralizedCapture',
 GAUSSDB_CAPTURE_TOPOLOGY_NOT_CONFIRMED:'connectionCheckGaussTopologyPending',
 GAUSSDB_DN_CAPTURE_NOT_ATTEMPTED:'connectionCheckGaussDnCapturePending',
 GAUSSDB_DISTRIBUTED_CAPTURE_NOT_ATTEMPTED:'connectionCheckGaussCapturePending',
 GAUSSDB_DISTRIBUTED_SNAPSHOT_SUPPORTED:'connectionCheckGaussSnapshotSupported'
};
const verdictClasses={VERIFIED:'good',FAILED:'bad',UNKNOWN:'warn'};
let current=null;
function text(tag,value='',className=''){
 const node=document.createElement(tag);node.textContent=value;if(className)node.className=className;return node;
}
function close(){
 if(!current)return;
 const {dialog}=current;current=null;dialog.close();dialog.remove();
}
function guidance(check, needsHelp){
 const detail=text('details','','connection-check-guidance');
 detail.open=check.status==='FAILED'||needsHelp&&check.id==='GAUSSDB_TOPOLOGY';
 const hasResult=Object.keys(check.details||{}).some(key=>key!=='expectedProduct');
 const queryLabel=hasResult?'connectionCheckExecutedSql':'connectionCheckReadOnlySql';
 detail.append(text('summary',t(needsHelp?'connectionCheckHow':queryLabel)));
 const fix=fixes[check.id];
 if(needsHelp){
  const hintKey=evidenceHints[check.evidence]||(check.id==='SOURCE_CDC'?'connectionCheckAfterFailures':
   fix?'connectionFix_'+check.id:'connectionHint_'+check.id);
  if(zh[hintKey])detail.append(text('p',t(hintKey)));
 }
 if(check.verificationSql?.length){
  if(needsHelp)detail.append(text('p',t(queryLabel),'subtle'));
  for(const sql of check.verificationSql)detail.append(text('pre',sql.trim()));
  if(!hasResult)detail.append(text('p',t('connectionCheckNoQueryResult'),'subtle'));
 }else if(fix?.[2]){
  detail.append(text('p',t('connectionCheckVerify'),'subtle'),text('pre',fix[2]));
 }
 if(fix?.[3]&&check.status==='FAILED')detail.append(text('p',t('connectionCheckChange'),'subtle'),text('pre',fix[3]));
 return detail;
}
function render(){
 if(!current)return;
 const {title,content,description,cancel,retry,entry,role,journalNamespace,observation,error}=current;
 title.textContent=t(journalNamespace?'connectionCheckJournal':role==='SOURCE'?'connectionCheckSource':'connectionCheckSink')+' · '+entry.name;
 if(journalNamespace)title.textContent+=' · '+journalNamespace;
 cancel.setAttribute('aria-label',t('connectionClose'));
 description.textContent=t('connectionCheckHelp');
 retry.textContent=t('connectionCheckRetry');
 retry.disabled=!error&&!observation;
 content.replaceChildren();
 if(error){content.append(text('p',error,'error'));return;}
 if(!observation){content.append(text('p',t('pending'),'subtle'));return;}
 content.append(text('p',t('connectionTestNode')+' · '+observation.nodeId+' · '+new Date(observation.observedAt).toLocaleString(),'subtle'));
 const results=text('ul','','connection-check-results');
 for(const check of observation.checks){
  const row=text('li'),label=text('strong',items[check.id]?t('connectionCheck_'+check.id):check.id);
  const verdict=text('span',t('connectionCheck_'+check.status),'badge '+(verdictClasses[check.status]||''));
  row.append(label,verdict);
  if(check.details?.expectedProduct){
   const product=window.RivomeshConnections?.productLabel(check.details.expectedProduct)||check.details.expectedProduct;
   row.append(text('p',t('connectionCheckExpectedProduct')+' · '+product,'subtle'));
  }
  const details=['serverVersion','kernel','coordinators','dataNodes','dataNode','walLevel','slots','senders','canCreateSlot','roleReplication','logicalSlots']
   .filter(key=>check.details?.[key]!=null)
   .map(key=>t('connectionCheckDetail_'+key)+' '+check.details[key]);
  if(details.length)row.append(text('p',t('connectionCheckSqlResult')+' · '+details.join(' · '),'subtle'));
  if(check.id==='GAUSSDB_COORDINATOR_SLOTS'&&check.status==='VERIFIED'){
   row.append(text('p',t('connectionCheckGaussSlotScope'),'subtle'));
  }
  const hint=evidenceHints[check.evidence]||'connectionHint_'+check.id;
  if((check.status==='NOT_CHECKED'||['GAUSSDB_DISTRIBUTED_SNAPSHOT_SUPPORTED','GAUSSDB_CENTRALIZED_SNAPSHOT_SUPPORTED','GAUSSDB_CENTRALIZED_OBSERVED'].includes(check.evidence))&&zh[hint])row.append(text('p',t(hint),'subtle'));
  const needsHelp=check.status==='FAILED'||check.status==='UNKNOWN';
  if(needsHelp&&check.evidence)row.append(text('code',check.evidence,'connection-check-evidence subtle'));
  if((needsHelp&&items[check.id])||check.verificationSql?.length)row.append(guidance(check,needsHelp));
  results.append(row);
 }
 content.append(results);
}
function open(entry,role,journalNamespace){
 if(!bridge.can('ACCOUNT_ADMIN'))return;
 close();
 const dialog=text('dialog','','managed-dialog'),content=text('section'),title=text('h2'),description=text('p','','subtle');
 const cancel=text('button','×','quiet'),retry=text('button','','quiet'),actions=text('div');cancel.type='button';cancel.onclick=close;
 retry.type='button';
 actions.append(retry);
 title.id='connection-readiness-title';dialog.setAttribute('aria-labelledby',title.id);
 dialog.addEventListener('cancel',event=>{event.preventDefault();close();});
 content.setAttribute('aria-live','polite');
 bridge.layoutDialog(dialog,title,cancel,[description,content],actions);
 document.body.append(dialog);
 const selected={dialog,title,description,content,cancel,retry,entry,role,journalNamespace};
 retry.onclick=()=>inspect(selected);
 current=selected;render();bridge.showManagedDialog(dialog);
 return inspect(selected);
}
async function inspect(selected){
 const {entry,role,journalNamespace}=selected;
 selected.error=null;selected.observation=null;render();
 try{
  const result=await bridge.api('/connections/'+encodeURIComponent(entry.id)+'/preflight',{
   method:'POST',headers:{'Content-Type':'application/json','X-Request-ID':bridge.requestId()},
   body:JSON.stringify({expectedRevision:entry.revision,role,...(journalNamespace?{journalNamespace}:{})})
  });
  if(current===selected&&result.revision===entry.revision&&result.role===role&&result.journalNamespace===journalNamespace)selected.observation=result;
  else if(current===selected)selected.error=t('CONNECTION_REVISION_CHANGED');
 }catch(error){if(current===selected)selected.error=error.message;}
 if(current===selected)render();
}
window.RivomeshConnectionReadiness={open,close,render};
})();

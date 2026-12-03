(()=>{
'use strict';
const bridge=window.RivomeshConfiguration,$=id=>document.getElementById(id),t=bridge.t;
bridge.register({
 connections:'连接',connectionOverview:'连接目录',connectionCreate:'添加连接',connectionEdit:'编辑',
 connectionId:'连接标识',connectionName:'显示名称',connectionProduct:'产品',connectionUsername:'账号',
 connectionIbmMqEndpointHelp:'填写主机、端口、队列管理器和 SVRCONN 通道。TLS 用 ibmmqs，并在 URL 指定 cipherSuite 和编码后的 peerName。',
 connectionDb2EndpointHelp:'填写 Db2 LUW 主机、端口及数据库名。TLS 连接在数据库名后添加 :sslConnection=true; 并使用受运行环境信任的证书。',
 connectionEndpoint:'连接地址',connectionCredential:'密码或令牌',connectionClear:'清除已保存的凭据',
 connectionEditTitle:'编辑连接',connectionCancel:'取消',connectionIdFixed:'创建后不能修改。',
 connectionCredentialHelp:'留空会沿用已保存的凭据。',
 connectionCredentialPresent:'已保存',connectionCredentialStored:'已保存，留空沿用',
 connectionCredentialRemoving:'保存后将清除当前凭据。',
 connectionCredentialChanged:'地址或账号已修改，请重新填写凭据或勾选清除。',
 connectionUsage:'连接用途',connectionRoleHelp:'默认使用上方的账号和凭据。需要时，可为每种用途设置独立凭据。',
 connectionRoleEnabled:'已启用',connectionRoleDisabled:'未启用',connectionRoleRequired:'当前任务必需',
 connectionRoleShared:'使用通用凭据',
 connectionEnableSource:'作为同步源',connectionEnableSink:'作为同步目标',
 connectionRoleUser:'独立账号（可选）',connectionRoleCredential:'独立密码或令牌（可选）',
 connectionRocketAccessKey:'独立 AccessKey（ACL 2.0）',connectionRocketSecretKey:'独立 SecretKey（ACL 2.0）',
 connectionUseSharedCredential:'清除独立凭据，使用共享凭据',connectionSourceDatabase:'检查源数据库（可选）',
 connectionBusinessSchema:'默认目标 schema（可选）',connectionManagementSchema:'默认管理 schema（可选）',
 connectionKafkaSourceBrokers:'其他 Broker 地址（主机:端口，逗号分隔）',
 CONNECTION_KAFKA_PROFILE_INVALID:'核对 Kafka 的 Broker 地址、协议、认证和 CA 路径。',
 connectionPulsarListener:'Pulsar 监听器名称（可选）',
 CONNECTION_PULSAR_LISTENER_NAME_INVALID:'请输入 Broker 已配置的监听器名称，首字符须为字母或数字。',
 CONNECTION_ROLES_INVALID:'至少选择一种可用的连接用途，并核对该用途的参数。',
 CONNECTION_ROLE_DISABLED:'这个连接尚未启用所需的用途。请编辑连接后再试。',
 CONNECTION_ROLE_UNAVAILABLE:'这个产品的该用途暂不可用。请查看适配器能力。',
 connectionSave:'保存连接',connectionSaved:'连接已保存。',connectionReload:'刷新连接',connectionNext:'下一页',
 connectionEmpty:'尚未添加连接。可以先保存连接地址及账号。',connectionClose:'关闭',
 connectionOpenSite:'访问产品官网',connectionBrandCredits:'产品标识来源与归属',
 connectionRedisTrademark:'Redis® 是 Redis Ltd. 的注册商标，相关权利归 Redis Ltd. 所有。RivoMesh 与 Redis Ltd. 无隶属关系。',
 connectionChooseSaved:'选择已保存的连接',
 connectionJournalChoice:'日志数据库连接',connectionWizardRetry:'重试加载连接',connectionWizardMore:'加载更多连接',
 connectionSourceChoice:'源连接',connectionOracleRootChoice:'Oracle 根库连接',connectionTargetChoice:'目标连接',
 connectionOraclePair:'请同时选择两个不同的连接，分别用于 Oracle 根库和 PDB。',
 CONNECTION_BINDING_INVALID:'请核对连接标识、修订和目标映射。',
 CONNECTION_PRODUCT_MISMATCH:'所选连接与源或目标产品不匹配。',
 CONNECTION_ORACLE_ROOT_REQUIRED:'Oracle 同步需要一个独立的根库连接。',
 connectionMysqlGroupMembers:'其他 MySQL Group Replication 成员（主机:端口，逗号分隔）',
 CONNECTION_MYSQL_GROUP_INVALID:'请使用不同的组成员地址，并将首选地址填写在连接地址中。',
 CONNECTION_MYSQL_GROUP_PROFILE_REQUIRED:'为此任务选择保存了全部候选成员的 MySQL 源连接。',
 CONNECTION_MYSQL_CAPTURE_TLS_MISMATCH:'当前任务的 binlog TLS 模式与连接不同。请先核对并更新任务的 TLS 配置。',
 CONNECTION_MYSQL_CAPTURE_TLS_INVALID:'请核对 MySQL 地址中的 TLS 参数。',
 CONNECTION_MYSQL_CAPTURE_TLS_PROFILE_REQUIRED:'请使用执行节点的 JVM 信任库。JDBC 专用证书配置不能直接用于 binlog 连接。',
 CONNECTION_MYSQL_SINGLE_ADDRESS_REQUIRED:'此绑定需要单地址 MySQL。多地址请在任务配置中设置。',
 connection_UNTESTED:'待测试',connection_REACHABLE:'连接通过',connection_FAILED:'连接失败',
 connectionTest:'从当前节点测试',connectionTesting:'测试中',connectionTestNode:'测试节点',
 connectionTestSource:'测试源端登录',connectionTestSink:'测试目标端登录',connectionTestShared:'共享登录',
 connectionTestRevision:'连接修订',connectionTestObservedAt:'测试时间',
 connectionProbeExecutor:'连接操作执行节点',connectionProbeCurrent:'当前控制台节点',connectionProbeMoreNodes:'加载更多节点',
 connectionTestIdentity:'检查数据库身份',connectionIdentityVerified:'数据库身份已验证',
 connectionIdentityOnly:'支持数据库身份检查。分布式写入待验证。',
 connectionGaussCatalogScope:'单机档案支持全量读取、目标写入和外部同步日志。商用分布式档案可查看目录，写入待实库验收。',
 connectionHistory:'测试历史',connectionLatency:'测试耗时',
 connectionHistoryNode:'当前节点记录的测试耗时。',connectionDay:'最近 24 小时',
 connectionWeek:'最近 7 天',connectionMonth:'最近 30 天',
 CONNECTION_REACHABLE:'登录及连接通过',CONNECTION_TIMEOUT:'等待连接超时',
 CONNECTION_AUTHENTICATION_REJECTED:'源服务拒绝登录，请核对账号和凭据。',
 CONNECTION_NETWORK_UNAVAILABLE:'当前执行节点无法访问该地址。请检查主机和端口。同一 Docker 网络使用数据库服务名；Docker Desktop 访问宿主机端口时使用 host.docker.internal。',
 CONNECTION_DRIVER_UNAVAILABLE:'当前节点缺少对应的 JDBC 驱动。',
 CONNECTION_PROBE_FAILED:'连接初始化失败。请检查服务地址与连接参数。',
 CONNECTION_KAFKA_DESTINATION_PROFILE_REQUIRED:'请编辑 Kafka 目标连接，设置安全协议与 SASL 机制后重新测试。',
 CONNECTION_PROBE_BUSY:'本节点正在处理其他连接测试，请稍后重试。',
 CONNECTION_EXECUTOR_INVALID:'请选择有效的连接测试节点。',
 CONNECTION_EXECUTOR_UNAVAILABLE:'所选执行节点当前不可用，请刷新连接目录或另选节点。',
 CONNECTION_EXECUTOR_TIMEOUT:'所选执行节点未及时返回结果，请稍后重试。',
 CONNECTION_PROFILE_MISMATCH:'数据库实际身份与所选产品不匹配。请核对引擎和连接地址。',
 CONNECTION_ROLE_INVALID:'请选用该连接已经启用的用途。',
 CONNECTION_TEST_SUPERSEDED:'连接测试结果已变化，请重新测试。',
 connection_SOURCE:'源端',connection_SINK:'目标端',connection_SQL:'SQL 工作区',connectionEnableSql:'用于 SQL 工作区',
 CONNECTION_EXISTS:'该连接标识已使用。',CONNECTION_ID_INVALID:'连接标识须以小写字母或数字开头。',
 CONNECTION_NOT_FOUND:'找不到连接。请刷新目录。',CONNECTION_REVISION_CHANGED:'连接已被修改。请重新打开后编辑。',
 CONNECTION_ENDPOINT_INVALID:'连接地址与产品不匹配。请将密码或令牌填在专用字段中。',
 CONNECTION_ORACLE_SERVICE_REQUIRED:'请填写有效的 Oracle JDBC 地址，包含服务名或 SID。',
 connectionOracleEndpointHelp:'TCP 可使用 //主机:1521/服务名、主机:1521:SID 或逗号分隔的服务地址。TCPS 使用 DNS 主机名和服务名，通过 JVM 信任库校验服务器身份。',
 connectionOpenGaussEndpointHelp:'填写业务数据库名。可配置多个 JDBC 地址及 sslmode=verify-full，按连接节点的证书配置校验身份。',
 connectionGaussDbEndpointHelp:'填写业务数据库名和协调节点地址。分布式实例可配置多个协调节点，连接检查会识别实际拓扑。',
 ORACLE_JOURNAL_OWNER_REQUIRED:'Oracle 日志命名空间必须是已建好的 PDB 专用日志账号所属 Schema。',
 ORACLE_JOURNAL_CREATE_TABLE_REQUIRED:'请给 Oracle 日志账号授权 CREATE TABLE，并配置专用表空间配额。',
 CONNECTION_ORACLE_TCPS_OPTIONS_UNSUPPORTED:'请输入单个 DNS 主机、端口和服务名，例如 jdbc:oracle:thin:@tcps://oracle.example:2484/FREEPDB1。身份校验由系统自动启用。',
 CONNECTION_TLS_REJECTED:'TLS 连接未通过证书验证。请检查执行节点信任库与服务主机名。',
 CONNECTION_REENTER_CREDENTIAL:'地址或账号已改变。请输入该地址所用的凭据，或选择清除。',
 CONNECTION_REQUEST_INVALID:'请核对连接字段和长度。',CONNECTION_CREDENTIAL_INVALID:'凭据为空或超出长度限制。'
},{
 connections:'Connections',connectionOverview:'Connection directory',connectionCreate:'Add connection',connectionEdit:'Edit',
 connectionId:'Connection ID',connectionName:'Display name',connectionProduct:'Product',connectionUsername:'Account',
 connectionIbmMqEndpointHelp:'Enter the host, port, queue manager and SVRCONN channel. For TLS use ibmmqs with cipherSuite and URL-encoded peerName.',
 connectionDb2EndpointHelp:'Enter the Db2 LUW host, port and database name. For TLS append :sslConnection=true; and use a certificate trusted by the runtime.',
 connectionEndpoint:'Connection address',connectionCredential:'Password or token',connectionClear:'Clear the saved credential',
 connectionEditTitle:'Edit connection',connectionCancel:'Cancel',connectionIdFixed:'Fixed after creation.',
 connectionCredentialHelp:'Leave blank to keep the saved credential.',
 connectionCredentialPresent:'Saved',connectionCredentialStored:'Saved. Leave blank to keep it.',
 connectionCredentialRemoving:'Saving will clear this credential.',
 connectionCredentialChanged:'The address or account changed. Enter the credential again or select Clear.',
 connectionUsage:'Connection roles',connectionRoleHelp:'Roles use the account and credential above by default. Enter separate credentials for a role when needed.',
 connectionRoleEnabled:'Enabled',connectionRoleDisabled:'Disabled',connectionRoleRequired:'Required for this task',
 connectionRoleShared:'Uses the shared credential',
 connectionEnableSource:'Use as a source',connectionEnableSink:'Use as a destination',
 connectionRoleUser:'Separate account (optional)',connectionRoleCredential:'Separate password or token (optional)',
 connectionRocketAccessKey:'Separate AccessKey (ACL 2.0)',connectionRocketSecretKey:'Separate SecretKey (ACL 2.0)',
 connectionUseSharedCredential:'Clear the separate credential and use the shared one',connectionSourceDatabase:'Source database to check (optional)',
 connectionBusinessSchema:'Default destination schema (optional)',connectionManagementSchema:'Default management schema (optional)',
 connectionKafkaSourceBrokers:'Additional broker addresses (host:port, comma-separated)',
 CONNECTION_KAFKA_PROFILE_INVALID:'Check Kafka brokers, protocol, authentication and CA path.',
 connectionPulsarListener:'Pulsar listener name (optional)',
 CONNECTION_PULSAR_LISTENER_NAME_INVALID:'Enter a broker listener name that starts with a letter or number.',
 CONNECTION_ROLES_INVALID:'Select at least one supported role and check its settings.',
 CONNECTION_ROLE_DISABLED:'This connection does not have the required role enabled. Edit the connection and try again.',
 CONNECTION_ROLE_UNAVAILABLE:'This product role is currently unavailable. Check the adapter capabilities.',
 connectionSave:'Save connection',connectionSaved:'Connection saved.',connectionReload:'Refresh connections',connectionNext:'Next page',
 connectionEmpty:'No connections yet. Add a connection address and account to get started.',connectionClose:'Close',
 connectionOpenSite:'Open product website',connectionBrandCredits:'Logo sources and attribution',
 connectionRedisTrademark:'Redis® is a registered trademark of Redis Ltd. All rights therein are reserved to Redis Ltd. RivoMesh is independent of Redis Ltd.',
 connectionChooseSaved:'Choose a saved connection',
 connectionJournalChoice:'Journal database connection', connectionWizardRetry:'Retry loading connections',connectionWizardMore:'Load more connections',
 connectionSourceChoice:'Source connection',connectionOracleRootChoice:'Oracle root connection',connectionTargetChoice:'Destination connection',
 connectionOraclePair:'Choose two distinct connections for the Oracle root and the PDB.',
 CONNECTION_BINDING_INVALID:'Check the connection ID, revision and destination mapping.',
 CONNECTION_PRODUCT_MISMATCH:'The connection product differs from the selected source or destination.',
 CONNECTION_ORACLE_ROOT_REQUIRED:'Oracle synchronization needs a separate root connection.',
 connectionMysqlGroupMembers:'Additional MySQL Group Replication members (host:port, comma-separated)',
 CONNECTION_MYSQL_GROUP_INVALID:'Use distinct group members. Enter the preferred member as the connection endpoint.',
 CONNECTION_MYSQL_GROUP_PROFILE_REQUIRED:'Choose a saved MySQL source with the group members configured.',
 CONNECTION_MYSQL_CAPTURE_TLS_MISMATCH:'The current binlog TLS mode differs from the saved connection. Review and update the task TLS settings first.',
 CONNECTION_MYSQL_CAPTURE_TLS_INVALID:'Review the TLS options in the MySQL endpoint.',
 CONNECTION_MYSQL_CAPTURE_TLS_PROFILE_REQUIRED:'Use the worker JVM trust store. JDBC-specific certificate settings cannot be applied to binlog sessions.',
 CONNECTION_MYSQL_SINGLE_ADDRESS_REQUIRED:'This binding uses one MySQL address. Set multiple addresses in the task configuration.',
 connection_UNTESTED:'Untested',connection_REACHABLE:'Connected',connection_FAILED:'Connection failed',
 connectionTest:'Test from this node',connectionTesting:'Testing',connectionTestNode:'Tested on',
 connectionTestSource:'Test source login',connectionTestSink:'Test destination login',connectionTestShared:'Shared login',
 connectionTestRevision:'Connection revision',connectionTestObservedAt:'Test time',
 connectionProbeExecutor:'Connection executor',connectionProbeCurrent:'Current console node',connectionProbeMoreNodes:'Load more nodes',
 connectionTestIdentity:'Check database identity',connectionIdentityVerified:'Database identity verified',
 connectionIdentityOnly:'Database identity checks are available. Distributed writes await qualification.',
 connectionGaussCatalogScope:'The standalone profile supports snapshots, destination writes and external journals. The commercial distributed profile supports catalog browsing. Pipeline writes await native qualification.',
 connectionHistory:'Test history',connectionLatency:'Test duration',
 connectionHistoryNode:'Test durations recorded by this node.',connectionDay:'Last 24 hours',
 connectionWeek:'Last 7 days',connectionMonth:'Last 30 days',
 CONNECTION_REACHABLE:'Connection and sign-in passed',CONNECTION_TIMEOUT:'Connection timed out',
 CONNECTION_AUTHENTICATION_REJECTED:'The service rejected sign-in. Check the account and credential.',
 CONNECTION_NETWORK_UNAVAILABLE:'This execution node cannot reach the address. Check the host and port. Use the service name on a shared Docker network, or host.docker.internal for a port published on a Docker Desktop host.',
 CONNECTION_DRIVER_UNAVAILABLE:'This node is missing the JDBC driver.',
 CONNECTION_PROBE_FAILED:'Connection initialization failed. Check the service address and connection settings.',
 CONNECTION_KAFKA_DESTINATION_PROFILE_REQUIRED:'Edit the Kafka destination connection to set its security protocol and SASL mechanism, then test again.',
 CONNECTION_PROBE_BUSY:'This node is testing other connections. Try again shortly.',
 CONNECTION_EXECUTOR_INVALID:'Select a valid connection test node.',
 CONNECTION_EXECUTOR_UNAVAILABLE:'The selected executor is unavailable. Refresh connections or choose another node.',
 CONNECTION_EXECUTOR_TIMEOUT:'The selected executor did not respond in time. Retry shortly.',
 CONNECTION_PROFILE_MISMATCH:'The database identity differs from the selected product. Check the engine and address.',
 CONNECTION_ROLE_INVALID:'Select a role enabled for this connection.',
 CONNECTION_TEST_SUPERSEDED:'The last test result changed. Run the test again.',
 connection_SOURCE:'Source',connection_SINK:'Destination',connection_SQL:'SQL workspace',connectionEnableSql:'Use in the SQL workspace',
 CONNECTION_EXISTS:'This connection ID is already in use.',CONNECTION_ID_INVALID:'Start the connection ID with a lowercase letter or number.',
 CONNECTION_NOT_FOUND:'Connection unavailable. Refresh the directory.',CONNECTION_REVISION_CHANGED:'This connection changed. Reopen it before editing.',
 CONNECTION_ENDPOINT_INVALID:'Use an address for the selected product. Enter passwords and tokens in their own field.',
 CONNECTION_ORACLE_SERVICE_REQUIRED:'Enter a valid Oracle JDBC address with a service name or SID.',
 connectionOracleEndpointHelp:'For TCP use //host:1521/service, host:1521:SID, or a comma-separated service address list. TCPS uses a DNS hostname and service with JVM trust and identity checks.',
 connectionOpenGaussEndpointHelp:'Include the database name. JDBC supports multiple addresses and sslmode=verify-full with the node certificate configuration.',
 connectionGaussDbEndpointHelp:'Include the database name and coordinator addresses. The connection check identifies the actual cluster topology.',
 ORACLE_JOURNAL_OWNER_REQUIRED:'Use the schema of the provisioned Oracle PDB account dedicated to journal storage.',
 ORACLE_JOURNAL_CREATE_TABLE_REQUIRED:'Grant CREATE TABLE and provision a tablespace quota for the Oracle journal account.',
 CONNECTION_ORACLE_TCPS_OPTIONS_UNSUPPORTED:'Enter one DNS hostname, port and service name, for example jdbc:oracle:thin:@tcps://oracle.example:2484/FREEPDB1. Identity verification is enabled automatically.',
 CONNECTION_TLS_REJECTED:'TLS certificate verification failed. Check the executor trust store and the server hostname.',
 CONNECTION_REENTER_CREDENTIAL:'The address or account changed. Enter its credential or select Clear.',
 CONNECTION_REQUEST_INVALID:'Check the connection fields and lengths.',CONNECTION_CREDENTIAL_INVALID:'The credential is empty or too long.'
});
bridge.register({connectionStatusAccess:'授权查看状态',connectionStatusAccount:'控制台账号',connectionStatusIds:'允许查看的连接 ID',
 connectionStatusHelp:'从连接卡片复制 ID，用逗号或空格分隔。清空并保存可撤销授权。账号可查看名称、用途和测试状态。',
 connectionStatusNoAccounts:'暂无可授权的启用账号。',connectionStatusSave:'保存授权',connectionStatusSaved:'状态授权已保存。',
 connectionStatusEmpty:'你还没有获准查看的连接。',connectionStatusNotObserved:'暂无可查看的测试结果',
 CONNECTION_STATUS_ACCESS_INVALID:'请核对连接 ID，最多填写 200 个且不能重复。',
 CONNECTION_STATUS_ACCESS_CHANGED:'授权已被其他操作修改。请重新打开并读取。'},
 {connectionStatusAccess:'Grant status access',connectionStatusAccount:'Console account',connectionStatusIds:'Allowed connection IDs',
 connectionStatusHelp:'Copy IDs from the connection cards and separate them with commas or spaces. Clear the list to revoke access. The account can view names, roles and test status.',
 connectionStatusNoAccounts:'There are no active accounts to grant access to.',connectionStatusSave:'Save access',connectionStatusSaved:'Status access saved.',
 connectionStatusEmpty:'No connections have been shared with you.',connectionStatusNotObserved:'No accessible test result',
 CONNECTION_STATUS_ACCESS_INVALID:'Use up to 200 distinct connection IDs.',
 CONNECTION_STATUS_ACCESS_CHANGED:'Access changed in another session. Reopen this dialog to reload it.'});
bridge.register({
 connectionExpectedVersion:'源版本约束（可选）',connectionExpectedVersionHelp:'例如 MySQL 8.4、PostgreSQL 17、Oracle 19 或 SQL Server 16。留空时采用连接器的默认兼容范围。',
 connectionDetectedVersion:'探测版本',connectionVersionNotObserved:'尚未探测数据库版本，可在连接页面测试。',
 CONNECTION_SOURCE_VERSION_INVALID:'版本格式与所选源产品不符。',
 CONNECTION_SOURCE_VERSION_MISMATCH:'任务声明的版本与连接版本约束不符。'
},{
 connectionExpectedVersion:'Source version policy (optional)',connectionExpectedVersionHelp:'For example, MySQL 8.4, PostgreSQL 17, Oracle 19 or SQL Server 16. Leave blank to use the connector’s default compatibility policy.',
 connectionDetectedVersion:'Detected version',connectionVersionNotObserved:'Database version has not been observed. Test the connection to detect it.',
 CONNECTION_SOURCE_VERSION_INVALID:'The version format is invalid for the selected source product.',
 CONNECTION_SOURCE_VERSION_MISMATCH:'The task version conflicts with the saved connection policy.'
});
bridge.register({
 wizardChooseDatabase:'选择现有数据库',wizardChooseSchema:'选择现有 Schema',wizardChooseTargetTable:'选择现有目标表',
 wizardChooseSourceDatabase:'选择源数据库',wizardChooseSourceSchema:'选择源 Schema',wizardChooseSourceTables:'选择源表',
 wizardChooseFence:'选择围栏表',wizardSelectedSourceSchemas:'源 Schema',wizardSelectSourceScope:'请从连接目录选择缺少的源端对象。',wizardSelectTargetScope:'请从连接目录选择目标数据库或 Schema。',
 wizardPickSourceValue:'从连接目录选择',wizardEmptySourceChoice:'请至少勾选一项。',
 wizardSourceSingleCatalog:'请为同一次选择使用同一个数据库。',
 wizardTargetExistingOrCreate:'可选择现有对象。使用已有结构时请在预览中检查匹配情况。需要创建新对象时，可关闭并直接填写名称。',
 wizardScopeChooseTables:'请从实时目录勾选至少一张表。',wizardPublicationMatch:'PostgreSQL 发布必须与所选表完全一致。'
},{
 wizardChooseDatabase:'Choose an existing database',wizardChooseSchema:'Choose an existing schema',wizardChooseTargetTable:'Choose an existing destination table',
 wizardChooseSourceDatabase:'Choose source database',wizardChooseSourceSchema:'Choose source schemas',wizardChooseSourceTables:'Choose source tables',
 wizardChooseFence:'Choose fence table',wizardSelectedSourceSchemas:'Source schemas',wizardSelectSourceScope:'Choose the missing source object from the connection catalog.',wizardSelectTargetScope:'Choose the destination database or schema from the connection catalog.',
 wizardPickSourceValue:'Select from the connection catalog',wizardEmptySourceChoice:'Select at least one item.',
 wizardSourceSingleCatalog:'Select objects from one database at a time.',
 wizardTargetExistingOrCreate:'Choose an existing object and review its structure in the preview, or close this dialog and type a name for a new object.',
 wizardScopeChooseTables:'Select at least one table in the live catalog.',wizardPublicationMatch:'The PostgreSQL publication must contain exactly the selected tables.'
});
const versionedSources=new Set(['MYSQL','POSTGRESQL','OPENGAUSS','GAUSSDB','ORACLE','SQLSERVER']);
bridge.register({connectionSearchProducts:'筛选产品'}, {connectionSearchProducts:'Filter products'});
const names={POSTGRESQL:'PostgreSQL',MYSQL:'MySQL',ORACLE:'Oracle',
 OPENGAUSS:'openGauss',GAUSSDB:'GaussDB',
 POLARDB:'PolarDB MySQL',MARIADB:'MariaDB',PERCONA_SERVER:'Percona Server for MySQL',TIDB:'TiDB',
 SQLSERVER:'SQL Server',DM:'DM',KINGBASE:'Kingbase',CLICKHOUSE:'ClickHouse',DORIS:'Doris',HIVE:'Hive',IBM_DB2:'IBM Db2',
 SAP_HANA:'SAP HANA',STARROCKS:'StarRocks',GREENPLUM:'Greenplum',CLOUDBERRY:'Apache Cloudberry',
 MONGODB:'MongoDB',HBASE:'Apache HBase',OPENSEARCH:'OpenSearch',QDRANT:'Qdrant',APACHE_AGE:'Apache AGE',PARQUET:'Apache Parquet',REDIS:'Redis',OCEANBASE:'OceanBase',OSCAR:'Oscar',GBASE_8A:'GBase 8a',GBASE_8C:'GBase 8c',GBASE_8S:'GBase 8s',KAFKA:'Kafka',
 RABBITMQ:'RabbitMQ',RABBITMQ_QUEUE:'RabbitMQ Queue',RABBITMQ_STREAM:'RabbitMQ Stream',
 REDIS_STREAMS:'Redis® Streams',NATS_JETSTREAM:'NATS JetStream',PULSAR:'Pulsar',ROCKETMQ:'RocketMQ',
 EMQX:'EMQX (MQTT)',IBM_MQ:'IBM MQ',ACTIVEMQ_CLASSIC:'ActiveMQ Classic',ACTIVEMQ_ARTEMIS:'ActiveMQ Artemis'};
const gbaseMark=['gbase.png','https://www.gbase.cn/'];
const rabbitMark=['rabbitmq.svg','https://www.rabbitmq.com/'];
const marks={
 OPENGAUSS:['opengauss.png','https://opengauss.org/'],GAUSSDB:['gaussdb.png','https://www.huaweicloud.com/product/gaussdb'],
 MYSQL:['mysql.png','https://www.mysql.com/'],POSTGRESQL:['postgresql.svg','https://www.postgresql.org/'],
 ORACLE:['oracle.png','https://www.oracle.com/database/'],
 SQLSERVER:['sql-server.svg','https://www.microsoft.com/en-us/sql-server/'],
 DM:['dameng.png','https://www.dameng.com/'],OCEANBASE:['oceanbase.png','https://www.oceanbase.com/'],
 IBM_DB2:['ibm-db2.png','https://www.ibm.com/products/db2'],
 SAP_HANA:['sap-hana.png'],STARROCKS:['starrocks.png'],GREENPLUM:['greenplum.png'],CLOUDBERRY:['cloudberry.png'],
 MONGODB:['mongodb.png'],HBASE:['hbase.png'],OPENSEARCH:['opensearch.png'],QDRANT:['qdrant.png'],APACHE_AGE:['apache-age.png'],PARQUET:['parquet.png'],REDIS:['redis.png','https://redis.io/'],OSCAR:['oscar.png'],GBASE_8A:gbaseMark,GBASE_8C:gbaseMark,GBASE_8S:gbaseMark,
 POLARDB:['polardb.png','https://www.alibabacloud.com/product/polardb'],
 MARIADB:['mariadb.png','https://mariadb.com/'],PERCONA_SERVER:['percona-server.png','https://www.percona.com/software/mysql-database/percona-server'],
 TIDB:['tidb.png','https://www.pingcap.com/'],CLICKHOUSE:['clickhouse.svg','https://clickhouse.com/'],
 DORIS:['doris.png','https://doris.apache.org/'],HIVE:['hive.svg','https://hive.apache.org/'],
 KINGBASE:['kingbase.png','https://www.kingbase.com.cn/','connection-mark-wide'],
 KAFKA:['kafka.png','https://kafka.apache.org/'],PULSAR:['pulsar.png','https://pulsar.apache.org/'],
 RABBITMQ:rabbitMark,RABBITMQ_QUEUE:rabbitMark,RABBITMQ_STREAM:rabbitMark,
 REDIS_STREAMS:['redis.png','https://redis.io/docs/latest/develop/data-types/streams/'],
 ROCKETMQ:['rocketmq.png','https://rocketmq.apache.org/'],
 EMQX:['emqx.png','https://www.emqx.com/'],IBM_MQ:['ibm-mq.png','https://www.ibm.com/products/mq'],
 ACTIVEMQ_CLASSIC:['activemq-classic.png','https://activemq.apache.org/'],
 ACTIVEMQ_ARTEMIS:['artemis.png','https://artemis.apache.org/'],NATS_JETSTREAM:['nats.png','https://nats.io/']
};
bridge.register({
 connectionHanaEndpointHelp:'填写 SAP HANA JDBC 租户地址，执行节点需要 ngdbc 驱动。HANA Cloud 通常使用 443 端口和 TLS。',
 connectionMppEndpointHelp:'填写协调节点的 PostgreSQL JDBC 地址，并在地址中指定数据库。',
 connectionStarRocksEndpointHelp:'填写 StarRocks FE 的 MySQL 协议 SQL 地址，通常使用 9030 端口。',
 connectionMongoEndpointHelp:'在连接地址中指定数据库和 authSource。账号和密码分别保存。',
 connectionQdrantEndpointHelp:'填写 Qdrant REST 地址。启用鉴权时在凭据字段填写 API Key，账号留空。',
 connectionHbaseEndpointHelp:'填写 HBase REST 网关的 HTTP(S) 地址。HTTPS 支持网关的 Basic 认证。',
 connectionRedisKeyEndpointHelp:'填写 redis:// 或 rediss:// 地址，末尾的数字是 Redis 逻辑库号。',
 connectionOscarEndpointHelp:'填写原生 JDBC 地址和数据库名。执行节点需要厂商提供的 Oscar JDBC 驱动。',
 connectionPolarEndpointHelp:'使用阿里云 PolarDB MySQL JDBC 地址。源端通过稳定入口读取 InnoDB 全量。目标端和日志库使用主地址。',
 connectionMysqlVariantEndpointHelp:'使用 MySQL JDBC 地址，可附带 SSL 和超时参数。在下方可选用独立的源端、目标端和 SQL 账号。',
 connectionTidbEndpointHelp:'使用 TiDB 的 MySQL 协议 SQL 端口，通常为 4000。目标写入和同步日志使用悲观事务。',
 connectionDorisEndpointHelp:'这里填写 Doris FE 的 SQL 端口，通常为 9030。用作目标时，在任务向导另填 Worker 可达的 BE 或 Stream Load 网关 HTTP 地址。',
 connectionClickHouseEndpointHelp:'填写 Worker 可达的 HTTP(S) 地址。常见端口为 8123（HTTP）或 8443（HTTPS）。在向导中选择数据库。'
},{
 connectionHanaEndpointHelp:'Use a SAP HANA tenant JDBC endpoint. The execution node needs ngdbc. HANA Cloud typically uses TLS on port 443.',
 connectionMppEndpointHelp:'Enter the coordinator PostgreSQL JDBC endpoint and include the database.',
 connectionStarRocksEndpointHelp:'Use the StarRocks FE SQL endpoint over the MySQL protocol, typically port 9030.',
 connectionMongoEndpointHelp:'Include the database and authSource in the endpoint. Save the username and password separately.',
 connectionQdrantEndpointHelp:'Use the Qdrant REST endpoint. If authentication is enabled, store the API key as the credential and leave the username empty.',
 connectionHbaseEndpointHelp:'Use the HBase REST gateway over HTTP(S). HTTPS supports gateway Basic authentication.',
 connectionRedisKeyEndpointHelp:'Use a redis:// or rediss:// endpoint. The trailing number is the Redis logical database.',
 connectionOscarEndpointHelp:'Enter a native JDBC endpoint including the database. Install the vendor Oscar JDBC driver on the execution node.',
 connectionPolarEndpointHelp:'Use an Alibaba Cloud PolarDB for MySQL JDBC endpoint. The source reads full InnoDB snapshots through a stable endpoint. Destinations and journals use the primary endpoint.',
 connectionMysqlVariantEndpointHelp:'Use a MySQL JDBC address with optional SSL and timeout parameters. You can assign separate source, destination and SQL accounts below.',
 connectionTidbEndpointHelp:'Use the TiDB SQL port, commonly 4000. Destination writes and journals use pessimistic transactions.',
 connectionDorisEndpointHelp:'Enter the Doris FE SQL port, commonly 9030. Destination tasks also require a worker-accessible BE or Stream Load gateway HTTP origin.',
 connectionClickHouseEndpointHelp:'Enter a worker-accessible HTTP(S) endpoint. Common ports are 8123 for HTTP and 8443 for HTTPS. Select the database in the wizard.'
});
const hints={SAP_HANA:'jdbc:sap://hana.example:30015/?encrypt=true',
 STARROCKS:'jdbc:mysql://starrocks.example:9030/warehouse',GREENPLUM:'jdbc:postgresql://greenplum.example:5432/warehouse',
 CLOUDBERRY:'jdbc:postgresql://cloudberry.example:5432/warehouse',MONGODB:'mongodb://mongo.example:27017/application?authSource=admin',
 HBASE:'https://hbase-rest.example:8080',OPENSEARCH:'https://opensearch.example:9200',QDRANT:'https://qdrant.example:6333',APACHE_AGE:'jdbc:postgresql://age.example:5432/graphs',PARQUET:'parquet://local/documents',REDIS:'redis://redis.example:6379/0',OSCAR:'jdbc:oscar://oscar.example:2003/OSRDB',
 GBASE_8A:'jdbc:gbase://gbase8a.example:5258/warehouse?vcName=vc1',
 GBASE_8C:'jdbc:gbase8c://gbase8c.example:5432/database',
 GBASE_8S:'jdbc:gbasedbt-sqli://gbase8s.example:9088/business:GBASEDBTSERVER=gbase01;DB_LOCALE=zh_CN.utf8;CLIENT_LOCALE=zh_CN.utf8',
 HIVE:'jdbc:hive2://hive.example:10000/default',POLARDB:'jdbc:mysql://primary.example:3306/',MARIADB:'jdbc:mysql://mariadb.example:3306/',
 PERCONA_SERVER:'jdbc:mysql://percona.example:3306/',TIDB:'jdbc:mysql://tidb.example:4000/',MYSQL:'jdbc:mysql://mysql.example:3306',POSTGRESQL:'jdbc:postgresql://pg.example:5432/database',
 IBM_DB2:'jdbc:db2://db2.example:50000/APPDB',
 ORACLE:'jdbc:oracle:thin:@//oracle.example:1521/service',SQLSERVER:'jdbc:sqlserver://sql.example:1433;databaseName=database',
 OPENGAUSS:'jdbc:postgresql://opengauss.example:5432/database',GAUSSDB:'jdbc:postgresql://gaussdb.example:5432/database',
 KAFKA:'kafka://broker.example:9092',RABBITMQ:'amqps://broker.example:5671/%2F',
 RABBITMQ_QUEUE:'amqps://broker.example:5671/%2F',RABBITMQ_STREAM:'rabbitmq-stream://broker.example:5552/%2F',
 EMQX:'mqtts://broker.example:8883',IBM_MQ:'ibmmq://broker.example:1414/QM1/APP.SVRCONN',
 ACTIVEMQ_ARTEMIS:'artemis://broker.example:61616',ACTIVEMQ_CLASSIC:'activemq://broker.example:61616',
 ROCKETMQ:'rocketmq://nameserver.example:9876',
 CLICKHOUSE:'https://clickhouse.example:8443',DORIS:'jdbc:mysql://doris.example:9030'};
let catalog=null,entries=[],next=null,error='',visible=false,pending=false,pageGeneration=0,editorGeneration=0;
let connectionAfter='',connectionPages=[],connectionFilters={},connectionFilterOptions='';
const archivingConnections=new Set();
const connectionFilterForm=$('connection-filter');
bridge.register({
 connectionSearch:'搜索连接',connectionAllProducts:'全部产品',connectionApplyFilter:'筛选连接',
 connectionNoMatch:'未找到匹配的连接。',connectionArchive:'归档连接',connectionRestore:'恢复连接',
 CONNECTION_ARCHIVED:'连接已归档。恢复后可编辑和用于新任务。'
},{
 connectionSearch:'Search connections',connectionAllProducts:'All products',connectionApplyFilter:'Filter connections',
 connectionNoMatch:'No matching connections.',connectionArchive:'Archive connection',connectionRestore:'Restore connection',
 CONNECTION_ARCHIVED:'This connection is archived. Restore it to edit it or use it in a new task.'
});
let selected=null,saving=false,wizard=null,wizardEditor=null,sourceRepairEditor=null,history=null,statusDialog=null;
let probeNodes=[],probeNode='',probeNodesNext=null,probeNodesBusy=false,probeNodesError='',probeNodesVersion=0;
const testing=new Map();
const explorerCaptions={LOCAL_REDIS_STREAMS:'explorerStreamsOpen',LOCAL_KAFKA_TOPICS:'explorerTopicsOpen',LOCAL_NATS_STREAMS:'explorerStreamsOpen'};
function explorerCaption(product){
 const capability=product?.connectionExplorer;
 return typeof capability==='string'&&/^LOCAL_[A-Z0-9_]+$/.test(capability)?explorerCaptions[capability]||'explorerOpen':null;
}
const form=$('connection-form'),dialog=$('connection-dialog'),fields=form.elements;
const roleForms=[...form.querySelectorAll('[data-connection-role]')];
const pulsarListenerLabel=document.createElement('label'),pulsarListenerCaption=document.createElement('span');
const pulsarListener=document.createElement('input');
pulsarListenerLabel.classList.add('hidden');
pulsarListenerCaption.dataset.connectionsI18n='connectionPulsarListener';
pulsarListener.dataset.roleValue='listenerName';
pulsarListener.maxLength=128;
pulsarListener.autocomplete='off';
pulsarListenerLabel.append(pulsarListenerCaption,pulsarListener);
form.querySelector('[data-connection-role="SINK"] [data-role-fields]').append(pulsarListenerLabel);
bridge.register({connectionKafkaTaskSecurity:'在任务中配置'}, {connectionKafkaTaskSecurity:'Configure in the task'});
const kafkaFields={SOURCE:{},SINK:{}};
for(const role of ['SOURCE','SINK'])for(const [key,caption,choices] of [
 ['additionalBootstrapServers','connectionKafkaSourceBrokers',null],
 ['securityProtocol','kafkaSecurity',['PLAINTEXT','SSL','SASL_PLAINTEXT','SASL_SSL']],
 ['saslMechanism','kafkaMechanism',['PLAIN','SCRAM-SHA-256','SCRAM-SHA-512']],
 ['tlsTrustCertsFilePath','kafkaSourceCa',null]
]){
 const label=text('label','','hidden'),title=text('span'),input=text(choices?'select':'input');
 title.dataset.connectionsI18n=caption;
 if(choices){
  if(role==='SINK'&&key==='securityProtocol'){
   const option=text('option',t('connectionKafkaTaskSecurity'));option.value='';
   option.dataset.connectionsI18n='connectionKafkaTaskSecurity';input.append(option);
  }
  for(const value of choices){const option=text('option',value);option.value=value;input.append(option);}
 }
 else{input.autocomplete='off';input.maxLength=4096;}
 label.append(title,input);
 form.querySelector('[data-connection-role="'+role+'"] [data-role-fields]').append(label);
 kafkaFields[role][key]=input;
}
for(const group of Object.values(kafkaFields))group.securityProtocol.onchange=setInputs;
const mysqlGroupLabel=text('label','','hidden'),mysqlGroupTitle=text('span'),mysqlGroupInput=text('input');
mysqlGroupTitle.dataset.connectionsI18n='connectionMysqlGroupMembers';
mysqlGroupInput.maxLength=4096;
mysqlGroupInput.autocomplete='off';
mysqlGroupLabel.append(mysqlGroupTitle,mysqlGroupInput);
form.querySelector('[data-connection-role="SOURCE"] [data-role-fields]').append(mysqlGroupLabel);
const natsSourceLabel=text('label','','hidden'),natsSourceTitle=text('span'),natsSourceInput=text('input');
natsSourceTitle.dataset.connectionsI18n='natsSourceEndpoints';
natsSourceInput.maxLength=4096;
natsSourceInput.autocomplete='off';
natsSourceLabel.append(natsSourceTitle,natsSourceInput);
form.querySelector('[data-connection-role="SOURCE"] [data-role-fields]').append(natsSourceLabel);
const pulsarSourceFields={};
for(const [key,caption] of [['adminUrl','pulsarAdmin'],['cluster','pulsarCluster'],['listenerName','connectionPulsarListener'],
 ['tlsTrustCertsFilePath','kafkaSourceCa']]){
 const label=text('label','','hidden'),title=text('span'),input=text('input');
 title.dataset.connectionsI18n=caption;
 input.autocomplete='off';
 input.maxLength=['adminUrl','tlsTrustCertsFilePath'].includes(key)?4096:128;
 input.required=['adminUrl','cluster'].includes(key);
 label.append(title,input);
 form.querySelector('[data-connection-role="SOURCE"] [data-role-fields]').append(label);
 pulsarSourceFields[key]=input;
}
const savedBrokerProfiles={
 RABBITMQ_QUEUE:{key:'rabbitQueue',fields:[['adminUrl','rabbitAdmin']]},
 RABBITMQ_STREAM:{fields:[]},
 EMQX:{fields:[]},
 IBM_MQ:{fields:[]},
 ACTIVEMQ_ARTEMIS:{key:'artemis',fields:[['brokerName','connectionSourceBrokerName']]},
 ACTIVEMQ_CLASSIC:{key:'classic',fields:[['brokerName','connectionSourceBrokerName'],['adminUrl','classicAdmin']]},
 ROCKETMQ:{key:'rocketmq',fields:[['cluster','rocketCluster'],['broker','rocketBroker'],['endpoints','rocketSourceEndpoints',true]]}
};
bridge.register({rocketSourceEndpoints:'其他 NameServer（可选，逗号分隔）',connectionSourceBrokerName:'Broker 名称'},
 {rocketSourceEndpoints:'Additional NameServers (optional, comma-separated)',connectionSourceBrokerName:'Broker name'});
for(const profile of Object.values(savedBrokerProfiles))for(const setting of profile.fields){
 const [key,caption,list]=setting,label=text('label','','hidden'),title=text('span'),input=text('input');
 title.dataset.connectionsI18n=caption;
 input.required=!list;input.maxLength=key==='adminUrl'||list?4096:key==='brokerName'?128:127;input.autocomplete='off';
 label.append(title,input);
 form.querySelector('[data-connection-role="SOURCE"] [data-role-fields]').append(label);
 setting[3]=input;
}
function text(tag,value,className=''){
 const item=document.createElement(tag);item.textContent=value||'';if(className)item.className=className;return item;
}
bridge.register({
 connectionLoopbackEndpointHelp:'此地址从执行节点访问。部署在 Docker 时，127.0.0.1 和 localhost 指向容器自身。访问宿主机的发布端口可使用 host.docker.internal（Docker Desktop）。',
 connectionProduct_GAUSSDB:'GaussDB',gaussTopology_STANDALONE:'单机',gaussTopology_DISTRIBUTED:'商用分布式',gaussTopology_CENTRALIZED:'集中式',gaussTopology_DISTRIBUTED_DN:'分布式数据节点（DN）',gaussTopology_UNCONFIRMED:'拓扑待确认'
},{
 connectionLoopbackEndpointHelp:'The execution node opens this address. In Docker, 127.0.0.1 and localhost point to the container. On Docker Desktop, use host.docker.internal for a port published on the host.',
 connectionProduct_GAUSSDB:'GaussDB',gaussTopology_STANDALONE:'Standalone',gaussTopology_DISTRIBUTED:'Commercial distributed',gaussTopology_CENTRALIZED:'Centralized',gaussTopology_DISTRIBUTED_DN:'Distributed data node (DN)',gaussTopology_UNCONFIRMED:'Topology unconfirmed'
});
function rabbitProtocol(product){
 if(product==='RABBITMQ'||product==='RABBITMQ_QUEUE')return 'AMQP';
 if(product==='RABBITMQ_STREAM')return 'STREAM';
 return null;
}
function rabbitProtocolLabel(protocol){
 return t(protocol==='AMQP'?'connectionRabbitAmqp':'connectionRabbitStream');
}
function productLabel(product){
 const provider=messageConnector(product)||jdbcConnector(product)||analyticalConnector(product)||fileConnector(product);
 if(provider?.name)return provider.name;
 const key='connectionProduct_'+product,label=t(key);
 return label!==key?label:Object.hasOwn(names,product)?names[product]:product;
}
function messageConnector(product){return catalog?.find(row=>row.id===product)?.messageConnector;}
function jdbcConnector(product){return catalog?.find(row=>row.id===product)?.jdbcConnector;}
function analyticalConnector(product){return catalog?.find(row=>row.id===product)?.analyticalConnector;}
function fileConnector(product){return catalog?.find(row=>row.id===product)?.fileConnector;}
function providerProblem(product){return catalog?.find(row=>row.id===product)?.providerProblem;}
function providedFileProducts(){return (catalog||[]).filter(row=>row.fileConnector?.external&&row.fileConnector.available);}
function providedTargetProducts(){
 return (catalog||[]).filter(row=>[row.messageConnector,row.jdbcConnector,row.analyticalConnector,row.fileConnector].some(profile=>profile?.external&&profile.available));
}
function endpointHelp(){
 const field=$('connection-endpoint-help');
 const rabbit=rabbitProtocol(fields.product.value);
 const help=fileConnector(fields.product.value)?'mountedFileEndpointHelp':rabbit?(rabbit==='AMQP'?'connectionRabbitAmqpEndpoint':'connectionRabbitStreamEndpoint')
  :{SAP_HANA:'connectionHanaEndpointHelp',STARROCKS:'connectionStarRocksEndpointHelp',GREENPLUM:'connectionMppEndpointHelp',
    CLOUDBERRY:'connectionMppEndpointHelp',MONGODB:'connectionMongoEndpointHelp',HBASE:'connectionHbaseEndpointHelp',QDRANT:'connectionQdrantEndpointHelp',PARQUET:'parquetEndpointHelp',REDIS:'connectionRedisKeyEndpointHelp',
    OSCAR:'connectionOscarEndpointHelp',ORACLE:'connectionOracleEndpointHelp',OPENGAUSS:'connectionOpenGaussEndpointHelp',
    GAUSSDB:'connectionGaussDbEndpointHelp',POLARDB:'connectionPolarEndpointHelp',MARIADB:'connectionMysqlVariantEndpointHelp',
    PERCONA_SERVER:'connectionMysqlVariantEndpointHelp',TIDB:'connectionTidbEndpointHelp',DORIS:'connectionDorisEndpointHelp',
    CLICKHOUSE:'connectionClickHouseEndpointHelp',IBM_MQ:'connectionIbmMqEndpointHelp',IBM_DB2:'connectionDb2EndpointHelp'}[fields.product.value];
 const loopback=/(?:\/\/|@|,)\s*(?:127(?:\.\d{1,3}){3}|localhost|\[::1\])(?=[:/;,]|$)/i.test(fields.endpoint.value.trim());
 field.textContent=[help&&t(help),loopback&&t('connectionLoopbackEndpointHelp')].filter(Boolean).join(' ');
 field.classList.toggle('hidden',!field.textContent);
}
fields.endpoint.addEventListener('input',endpointHelp);
function credentialFeedback(){
 const help=$('connection-credential-help'),hasSaved=selected?.credentialConfigured===true;
 const clear=hasSaved&&fields.clearCredential.checked;
 const identityChanged=hasSaved&&(fields.endpoint.value.trim()!==selected.endpoint
  ||fields.username.value.trim()!==(selected.username||''));
 const needsCredential=identityChanged&&!fields.credential.value&&!clear;
 fields.credential.disabled=saving||clear||Boolean(fileConnector(fields.product.value));
 fields.credential.placeholder=hasSaved&&!identityChanged&&!clear?t('connectionCredentialPresent'):'';
 const key=clear?'connectionCredentialRemoving':needsCredential?'connectionCredentialChanged':
  hasSaved&&!identityChanged?'connectionCredentialHelp':null;
 const message=key?t(key):'';
 if(help.textContent!==message)help.textContent=message;
 help.hidden=!message;
 help.classList.toggle('connection-editor-attention',needsCredential);
}
for(const input of [fields.endpoint,fields.username,fields.credential])input.addEventListener('input',credentialFeedback);
fields.clearCredential.addEventListener('change',credentialFeedback);
function setInputs(){
 $('connection-title').textContent=t(selected?'connectionEditTitle':'connectionCreate');
 $('connection-close').setAttribute('aria-label',t('connectionClose'));
 const editName=$('connection-edit-name');
 editName.textContent=selected?.name||'';
 editName.hidden=!editName.textContent;
 $('connection-id-help').hidden=!selected;
 dialog.dataset.productFixed=String(Boolean(selected||wizardEditor||sourceRepairEditor));
 const mounted=Boolean(fileConnector(fields.product.value));
 fields.endpoint.placeholder=fileConnector(fields.product.value)?.endpointExample||hints[fields.product.value]
  ||(analyticalConnector(fields.product.value)?.engine==='CLICKHOUSE'?'http://db.example:8123':'');
 endpointHelp();

 for(const control of fields){
  control.disabled=saving||control===fields.product&&Boolean(selected||wizardEditor||sourceRepairEditor);
 }
 for(const input of [fields.username,fields.credential]){
  input.closest('label').hidden=mounted;
  if(mounted)input.disabled=true;
 }
 fields.endpoint.readOnly=Boolean(sourceRepairEditor);
 credentialFeedback();
 decorateProduct(fields.product,{rabbitProfiles:true});
 const pulsar=fields.product.value==='PULSAR';
 pulsarListenerLabel.classList.toggle('hidden',!pulsar);
 const pulsarSource=pulsar&&roleForms.find(group=>group.dataset.connectionRole==='SOURCE').querySelector('[data-role-enabled]').checked;
 const roles=availableRoles(fields.product.value);
 for(const group of roleForms){
  const role=group.dataset.connectionRole,supported=roles.includes(role)&&(!sourceRepairEditor||role==='SOURCE'),enabled=group.querySelector('[data-role-enabled]');
  const required=roleRequiredByWizard(role)||Boolean(sourceRepairEditor&&role==='SOURCE');
  enabled.disabled=saving||!supported||required;
  group.classList.toggle('hidden',!supported);
  group.dataset.enabled=String(enabled.checked);
  group.querySelector('[data-role-status]').textContent=t(required?'connectionRoleRequired':
   enabled.checked?'connectionRoleEnabled':'connectionRoleDisabled');
  const roleFields=group.querySelector('[data-role-fields]');
  roleFields.classList.toggle('hidden',!enabled.checked||mounted);
  const clear=group.querySelector('[data-role-clear]');
  for(const input of roleFields.querySelectorAll('input')){
   const schema=input.closest('[data-sql-role]');
   const messageRole=schema&&brokers.has(fields.product.value);
   const versionField=input.closest('[data-source-version]');
   const unsupportedVersion=versionField&&!versionedSources.has(fields.product.value);
   if(versionField)versionField.classList.toggle('hidden',Boolean(unsupportedVersion));
   const rocketSource=role==='SOURCE'&&fields.product.value==='ROCKETMQ';
   const labelKey=input.dataset.roleValue==='username'?(rocketSource?'connectionRocketAccessKey':'connectionRoleUser'):
    input.dataset.roleValue==='credential'?(rocketSource?'connectionRocketSecretKey':'connectionRoleCredential'):null;
   if(labelKey){
    const label=input.closest('label').querySelector('[data-connections-i18n]');
    label.dataset.connectionsI18n=labelKey;label.textContent=t(labelKey);
   }
   if(input.dataset.roleValue==='credential'){
    input.placeholder=clear.checked?t('connectionRoleShared'):selected?.roles?.[role]?.credentialOverride
     ?t('connectionCredentialStored'):selected?.credentialConfigured?t('connectionRoleShared'):'';
   }
   if(schema)schema.classList.toggle('hidden',messageRole);
   input.disabled=mounted||saving||!supported||!enabled.checked||Boolean(messageRole)||Boolean(unsupportedVersion)||input===pulsarListener&&!pulsar
    ||input.dataset.roleValue==='credential'&&clear.checked;
  }
 }
 for(const [role,group] of Object.entries(kafkaFields)){
  const active=fields.product.value==='KAFKA'&&roleForms.find(form=>form.dataset.connectionRole===role)
   .querySelector('[data-role-enabled]').checked;
  const protocol=group.securityProtocol.value;
  for(const [key,input] of Object.entries(group)){
   const visible=active&&(key==='securityProtocol'||protocol&&(key==='saslMechanism'?protocol.startsWith('SASL_')
    :key==='tlsTrustCertsFilePath'?protocol.endsWith('SSL'):true));
   input.closest('label').classList.toggle('hidden',!visible);
   input.disabled=saving||!visible;
  }
 }
 for(const input of Object.values(pulsarSourceFields)){
  input.disabled=saving||!pulsarSource;
  input.closest('label').classList.toggle('hidden',!pulsarSource);
 }
 const sourceEnabled=roleForms.find(group=>group.dataset.connectionRole==='SOURCE').querySelector('[data-role-enabled]').checked;
 for(const [product,profile] of Object.entries(savedBrokerProfiles))for(const [,,,input] of profile.fields){
  const enabled=sourceEnabled&&(fields.product.value===product
   ||product==='RABBITMQ_QUEUE'&&fields.product.value==='RABBITMQ');
  input.disabled=saving||!enabled;input.closest('label').classList.toggle('hidden',!enabled);
 }
 const natsSource=fields.product.value==='NATS_JETSTREAM'&&roleForms.find(group=>group.dataset.connectionRole==='SOURCE')
  .querySelector('[data-role-enabled]').checked;
 natsSourceLabel.classList.toggle('hidden',!natsSource);
 natsSourceInput.disabled=!natsSource||saving;
 const mysqlSource=fields.product.value==='MYSQL'&&roleForms.find(group=>group.dataset.connectionRole==='SOURCE')
  .querySelector('[data-role-enabled]').checked;
 mysqlGroupLabel.classList.toggle('hidden',!mysqlSource);
 mysqlGroupInput.disabled=!mysqlSource||saving;
}
const analytics=new Set(['CLICKHOUSE','DORIS','HIVE','GBASE_8A','STARROCKS','GREENPLUM','CLOUDBERRY']);
const brokers=new Set(['EMQX','ACTIVEMQ_ARTEMIS','ACTIVEMQ_CLASSIC','KAFKA','NATS_JETSTREAM','PULSAR',
 'RABBITMQ','REDIS_STREAMS',...Object.keys(savedBrokerProfiles)]);
function availableRoles(product){
 return [...new Set((catalog||[]).filter(row=>row.id===product)
  .flatMap(row=>row.roles?.map(capability=>capability.role)||[row.role]).filter(Boolean))];
}
function roleRequiredByWizard(role){
 return Boolean(wizardEditor&&wizardEditor.role===role);
}
function setRoleValues(entry){
 const roles=availableRoles(fields.product.value);
 for(const group of roleForms){
  const role=group.dataset.connectionRole,prior=entry?.roles?.[role];
  group.querySelector('[data-role-enabled]').checked=entry?.roles?Object.hasOwn(entry.roles,role)
   :entry?roles.includes(role):sourceRepairEditor?role==='SOURCE':wizardEditor?roleRequiredByWizard(role):role===roles[0];
  for(const input of group.querySelectorAll('[data-role-value]'))input.value=prior?.[input.dataset.roleValue]||'';
  const clear=group.querySelector('[data-role-clear]');
  clear.checked=false;
  group.querySelector('[data-role-clear-label]').classList.toggle('hidden',!prior?.credentialOverride);
 }
 for(const [role,group] of Object.entries(kafkaFields)){
  const kafka=entry?.roles?.[role]?.kafka;
  group.additionalBootstrapServers.value=(kafka?.additionalBootstrapServers||[]).join(', ');
  group.securityProtocol.value=kafka?.securityProtocol||(role==='SINK'?'':'PLAINTEXT');
  group.saslMechanism.value=kafka?.saslMechanism||'PLAIN';
  group.tlsTrustCertsFilePath.value=kafka?.tlsTrustCertsFilePath||'';
 }
 mysqlGroupInput.value=(entry?.roles?.SOURCE?.mysqlGroup?.additionalMembers||[]).join(', ');
 natsSourceInput.value=(entry?.roles?.SOURCE?.natsJetStream?.endpoints||[]).join(', ');
 const pulsar=entry?.roles?.SOURCE?.pulsar;
 for(const [key,input] of Object.entries(pulsarSourceFields))input.value=pulsar?.[key]??(key==='cluster'?'standalone':'');
 for(const profile of Object.values(savedBrokerProfiles))for(const [key,,list,input] of profile.fields){
  const value=entry?.roles?.SOURCE?.[profile.key]?.[key];
  input.value=list?(value||[]).join(', '):(value||'');
 }
 setInputs();
}
function brandLink(file,website,name,layout){
 const link=text('a','','connection-mark');
 if(layout)link.classList.add(layout);
 link.href=website;link.target='_blank';link.rel='noopener noreferrer';
 link.setAttribute('aria-label',t('connectionOpenSite')+' · '+name);
 const logo=text('img');logo.src='/brand/connections/'+file;logo.alt='';
 link.append(logo);return link;
}
function providerImage(product,url,box,fallback){
 if(typeof url!=='string'||!/^\/connector-logo\/[A-Z][A-Z0-9_]{0,31}\/[a-f0-9]{64}\.png$/.test(url)
    ||!url.startsWith('/connector-logo/'+product+'/'))return null;
 const image=text('img');image.alt='';image.src=url;
 image.addEventListener('error',()=>box.replaceWith(fallback()),{once:true});
 box.append(image);return box;
}
function brandMark(product,logo=(messageConnector(product)||jdbcConnector(product)||analyticalConnector(product)||fileConnector(product))?.logo){
 const provider=providerImage(product,logo,text('span','','connection-mark'),()=>brandMark(product,''));
 if(provider)return provider;
 if(!Object.hasOwn(marks,product)){
  const badge=text('span','','connection-mark connection-mark-neutral');
  badge.setAttribute('aria-hidden','true');
  const ns='http://www.w3.org/2000/svg',icon=document.createElementNS(ns,'svg'),path=document.createElementNS(ns,'path');
  icon.setAttribute('viewBox','0 0 24 24');
  const shape=analytics.has(product)?'M3 19h18M6 16v-4m6 4V8m6 8V4'
   :brokers.has(product)||messageConnector(product)?'M4 6h16v12H4z M4 7l8 6 8-6'
   :'M5 6a7 3 0 1 0 14 0A7 3 0 1 0 5 6M5 6v12a7 3 0 0 0 14 0V6M5 12a7 3 0 0 0 14 0';
  path.setAttribute('d',shape);
  icon.append(path);badge.append(icon);return badge;
 }
 const [file,website,layout]=marks[product];
 return brandLink(file,website,names[product]||product,layout);
}
const productPickers=new WeakMap();
let productPickerId=0;

function productIcon(product,logo=(messageConnector(product)||jdbcConnector(product)||analyticalConnector(product)||fileConnector(product))?.logo){
 const box=text('span','','connection-product-icon');
 box.setAttribute('aria-hidden','true');
 const provider=providerImage(product,logo,box,()=>productIcon(product,''));
 if(provider)return provider;
 const key=product==='GAUSS'?'OPENGAUSS':product;
 const file=Object.hasOwn(marks,key)?marks[key][0]:null;
 if(file){
  const image=text('img');
  image.src='/brand/connections/'+file;image.alt='';
  box.append(image);
 }else{
  box.append(text('span',productLabel(product).slice(0,2)));
 }
 return box;
}

function productGroup(product){
 if(fileConnector(product))return 'adapterCategory_LAKEHOUSE';
 if(brokers.has(product)||messageConnector(product)||product.startsWith('RABBITMQ_'))return 'connectionMessagingProducts';
 if(['MONGODB','HBASE','REDIS'].includes(product))return 'adapterCategory_NOSQL';
 if(product==='OPENSEARCH')return 'adapterCategory_SEARCH';
 if(product==='QDRANT')return 'adapterCategory_VECTOR';
 if(product==='APACHE_AGE')return 'adapterCategory_GRAPH';
 if(product==='PARQUET')return 'adapterCategory_LAKEHOUSE';
 return analytics.has(product)?'connectionAnalyticsProducts':'connectionDatabaseProducts';
}

function createProductPicker(select, settings={}){
 const productFor=option=>option?.dataset.product||option?.value||'';
 const optionName=option=>option?.dataset.pickerName||option?.textContent||'';
 const optionContext=option=>option?.dataset.pickerContext||'';
 const label=select.parentElement,caption=label.querySelector('span');
 const picker=text('div','','connection-product-picker');
 const toggle=text('button','','connection-product-toggle');
 const value=text('span','','connection-product-name');
 const context=text('span','','connection-product-context');
 const panel=text('div','','connection-product-panel');
 const search=text('input'),list=text('div','','connection-product-list');
 const protocolField=text('label','','connection-product-protocol');
 const protocolCaption=text('span'),protocolSelect=document.createElement('select');
 protocolField.append(protocolCaption,protocolSelect);
 protocolField.hidden=true;
 const profileFor=option=>settings.rabbitProfiles?rabbitProtocol(option?.value):null;
 const rabbitOptions=()=>[...select.options].filter(option=>!option.hidden&&profileFor(option));
 const id='product-picker-'+(++productPickerId);
 picker.classList.add('connection-product-field');
 if(settings.compact)picker.classList.add('connection-product-compact');
 caption.id=id+'-label';caption.classList.add('connection-product-caption');
 value.id=id+'-value';panel.id=id+'-options';
 toggle.type='button';toggle.setAttribute('aria-expanded','false');
 toggle.setAttribute('aria-labelledby',caption.id+' '+value.id);
 toggle.setAttribute('aria-controls',panel.id);
 search.type='search';search.autocomplete='off';
 search.enterKeyHint='done';
 const popover=typeof panel.showPopover==='function';
 if(popover)panel.setAttribute('popover','auto');
 else panel.hidden=true;
 label.replaceWith(picker);
 picker.append(caption,select,toggle,panel);
 if(settings.rabbitProfiles)picker.append(protocolField);
 select.hidden=true;
 panel.append(search,list);

 const isOpen=()=>popover?panel.matches(':popover-open'):!panel.hidden;
 let observers;
 function close(){
  if(isOpen()){
   if(popover)panel.hidePopover();
   else panel.hidden=true;
  }
  toggle.setAttribute('aria-expanded','false');
  observers?.abort();
 }
 function position(){
  const trigger=toggle.getBoundingClientRect(),viewport=window.visualViewport;
  const top=viewport?.offsetTop??0, height=viewport?.height??document.documentElement.clientHeight;
  const below=top+height-trigger.bottom-12,above=trigger.top-top-12;
  const placeAbove=below<220&&above>below;
  panel.style.left=trigger.left+'px';
  panel.style.width=trigger.width+'px';
  panel.style.maxHeight=Math.max(0,Math.min(384,placeAbove?above:below))+'px';
  panel.style.top=placeAbove?'auto':trigger.bottom+6+'px';
  panel.style.bottom=placeAbove?document.documentElement.clientHeight-trigger.top+6+'px':'auto';
 }
 function choose(option){
  select.value=option.value;
  select.dispatchEvent(new Event('change',{bubbles:true}));
 }
 protocolSelect.onchange=()=>{
  const option=rabbitOptions().find(option=>option.value===protocolSelect.value&&!option.disabled);
  if(option)choose(option);
 };
 function refreshOptions(){
  const filter=search.value.trim().toLowerCase();
  list.replaceChildren();
  const groups=new Map();
  const rabbit=rabbitOptions();
  let rabbitAdded=false;
  for(const option of select.options){
   if(option.hidden||(settings.omitEmpty&&!option.value))continue;
   const rabbitFamily=profileFor(option);
   if(rabbitFamily&&rabbitAdded)continue;
   if(rabbitFamily)rabbitAdded=true;
   const names=rabbitFamily?['RabbitMQ',...rabbit.flatMap(profile=>[profile.value,rabbitProtocolLabel(profileFor(profile))])]
    :[option.textContent,option.value,optionContext(option)];
   if(!names.some(name=>name.toLowerCase().includes(filter)))continue;
   const category=settings.compact?null:productGroup(productFor(option));
   if(category&&!groups.has(category)){
    const group=text('div');
    group.setAttribute('role','group');group.setAttribute('aria-label',t(category));
    group.append(text('p',t(category),'connection-product-group'));
    list.append(group);groups.set(category,group);
   }
   const item=text('button','','connection-product-option');
   const available=rabbit.filter(profile=>!profile.disabled);
   item.type='button';item.disabled=rabbitFamily?!available.length:option.disabled;
   item.dataset.product=rabbitFamily?'RABBITMQ':option.value;
   item.setAttribute('aria-pressed',String(rabbitFamily?Boolean(profileFor(select.selectedOptions[0])):option.selected));
   const name=text('span',rabbitFamily?'RabbitMQ':optionName(option),'connection-product-name');
   if(settings.compact){
    const identity=text('span','','connection-product-identity');
    identity.append(name);
    if(optionContext(option))identity.append(text('span',optionContext(option),'connection-product-context'));
    item.append(productIcon(productFor(option)),identity);
    item.title=option.textContent;
   }else item.append(productIcon(productFor(option)),name);
   if(rabbitFamily){
    if(available.length)item.append(text('small',available.map(profile=>rabbitProtocolLabel(profileFor(profile))).join(' · ')));
   }else if(select===$('connection-form')?.elements.product){
    const roles=availableRoles(option.value);
    if(roles.length)item.append(text('small',roles.map(role=>t('connection_'+role)).join(' · ')));
   }
   item.onclick=()=>{
    close();toggle.focus({preventScroll:true});
    if(rabbitFamily){
     const next=available.find(profile=>profile.selected)||available[0];
     if(next&&!next.selected)choose(next);
     if(available.length>1)protocolSelect.focus({preventScroll:true});
    }else choose(option);
   };
   (groups.get(category)||list).append(item);
  }
  if(!list.children.length){
   const empty=text('p',t(settings.emptyLabel||'connectionProductNoMatch'),'connection-product-empty');
   empty.setAttribute('role','status');list.append(empty);
  }
 }
 function open(){
  search.value='';refreshOptions();
  if(popover){
   position();
   panel.showPopover();
  }else panel.hidden=false;
  toggle.setAttribute('aria-expanded','true');
  observers=new AbortController();
  const signal=observers.signal;
  if(popover){
   window.addEventListener('resize',position,{signal});
   window.visualViewport?.addEventListener('resize',position,{signal});
   window.addEventListener('scroll',event=>{
    if(!(event.target instanceof Node)||!panel.contains(event.target))position();
   },{capture:true,signal});
  }else document.addEventListener('pointerdown',event=>{
   if(!picker.contains(event.target))close();
  },{signal});
  search.focus({preventScroll:true});
 }
 // WebKit may focus the dialog on mouse down rather than the option. Keep the search focused until click.
 list.addEventListener('mousedown',event=>{
  if(event.button===0&&event.target.closest('.connection-product-option:not(:disabled)'))event.preventDefault();
 });
 toggle.onclick=()=>isOpen()?close():open();
 panel.addEventListener('toggle',()=>{if(!isOpen())close();});
 picker.addEventListener('focusout',event=>{
  if(event.relatedTarget&&!picker.contains(event.relatedTarget))close();
 });
 picker.addEventListener('keydown',event=>{
  if(event.key==='ArrowDown'&&event.target===toggle&&!isOpen()){
   event.preventDefault();open();return;
  }
  if(!isOpen())return;
  if(event.key==='Escape'){
   event.preventDefault();event.stopPropagation();
   close();toggle.focus({preventScroll:true});return;
  }
  const choices=[...list.querySelectorAll('button:not(:disabled)')];
  if(event.target===search&&event.key==='Enter'){
   event.preventDefault();choices[0]?.click();return;
  }
  if(!['ArrowUp','ArrowDown','Home','End'].includes(event.key)||!choices.length)return;
  if(event.target===search&&['Home','End'].includes(event.key))return;
  event.preventDefault();
  const index=choices.indexOf(document.activeElement);
  const next=event.key==='Home'?0:event.key==='End'?choices.length-1:
   event.key==='ArrowDown'?Math.min(index+1,choices.length-1):index<=0?choices.length-1:index-1;
  choices[next].focus();
 });
 search.oninput=refreshOptions;
 return ()=>{
  toggle.disabled=select.disabled;
  const selected=select.selectedOptions[0], protocol=profileFor(selected);
  value.textContent=protocol?'RabbitMQ':optionName(selected)||caption.textContent;
  protocolField.hidden=!protocol;
  if(protocol){
   protocolCaption.textContent=t('connectionRabbitProtocol');
   const profiles=rabbitOptions();
   protocolSelect.replaceChildren(...profiles.map(profile=>{
    const option=text('option',rabbitProtocolLabel(profileFor(profile)));option.value=profile.value;
    option.disabled=profile.disabled;return option;
   }));
   protocolSelect.value=select.value;
   protocolSelect.disabled=select.disabled||profiles.filter(profile=>!profile.disabled).length===1;
  }
  if(settings.compact){
   const identity=text('span','','connection-product-identity');
   context.textContent=optionContext(selected);
   context.id=id+'-context';
   context.hidden=!context.textContent;
   identity.append(value,context);
   toggle.replaceChildren(productIcon(productFor(selected)),identity);
   toggle.setAttribute('aria-labelledby',[caption.id,value.id,...(context.hidden?[]:[context.id])].join(' '));
   toggle.title=selected?.textContent||'';
  }else toggle.replaceChildren(productIcon(productFor(selected)),value);
  search.placeholder=t(settings.searchLabel||'connectionSearchProducts');
  search.setAttribute('aria-label',search.placeholder);
  if(select.disabled)close();
  else if(isOpen())refreshOptions();
 };
}

function decorateProduct(select, settings){
 if(!productPickers.has(select))productPickers.set(select,createProductPicker(select,settings));
 productPickers.get(select)();
}

bridge.register({
 connectionRabbitProtocol:'RabbitMQ 协议',connectionRabbitAmqp:'AMQP 队列',connectionRabbitStream:'原生 Stream',
 connectionRabbitAmqpEndpoint:'填写 AMQP 监听地址，使用 amqp:// 或 amqps://。',
 connectionRabbitStreamEndpoint:'填写 Broker 公布的 Stream 地址。多个地址用英文逗号连接，不加空格。TLS 使用 rabbitmq-stream+tls://，证书由执行节点校验。',
 connectionProductNoMatch:'没有匹配的产品',connectionMessagingProducts:'消息系统',
 connectionAnalyticsProducts:'分析库',connectionDatabaseProducts:'关系数据库'
},{
 connectionRabbitProtocol:'RabbitMQ protocol',connectionRabbitAmqp:'AMQP queues',connectionRabbitStream:'Native Stream',
 connectionRabbitAmqpEndpoint:'Enter the AMQP listener address using amqp:// or amqps://.',
 connectionRabbitStreamEndpoint:'Enter the advertised Stream addresses separated by commas without spaces. Use rabbitmq-stream+tls:// for TLS with executor certificate verification.',
 connectionProductNoMatch:'No matching products',connectionMessagingProducts:'Messaging',
 connectionAnalyticsProducts:'Analytics',connectionDatabaseProducts:'Relational databases'
});
function replacementFor(opener){
 const previous=opener?.closest('[data-connection-card]');
 if(!visible||!previous)return null;
 const key=control=>control.dataset.connectionAction||control.dataset.connectionCheck||control.getAttribute('href');
 const action=key(opener);
 if(!action)return null;
 const card=[...$('connection-list').children].find(item=>item.dataset.connectionCard===previous.dataset.connectionCard);
 const replacement=card&&[...card.querySelectorAll('button:not(:disabled), a[href]')].find(control=>key(control)===action);
 return replacement||card?.querySelector('button[data-connection-action="edit"]')||$('connections-nav');
}
function renderProbeNodes(){
 const panel=$('connection-probe-executors');
 if(!panel)return;
 const enabled=catalog?.some(product=>product.connectionProbeRouting==='RATIS_EXECUTOR'||product.connectionExplorerRouting==='RATIS_EXECUTOR');
 panel.classList.toggle('hidden',!enabled);
 if(!enabled)return;
 const control=$('connection-probe-executor');
 const current=text('option',t('connectionProbeCurrent'));current.value='';
 control.replaceChildren(current,...probeNodes.map(node=>{
  const option=text('option',node.id);option.value=node.id;return option;
 }));
 control.value=probeNode;
 const more=$('connection-probe-next');more.hidden=!probeNodesNext;more.disabled=probeNodesBusy;
 $('connection-probe-node-status').textContent=probeNodesError||(probeNodesBusy?t('pending'):'');
}
async function loadProbeNodes(after=''){
 if(probeNodesBusy||!catalog?.some(product=>product.connectionProbeRouting==='RATIS_EXECUTOR'||product.connectionExplorerRouting==='RATIS_EXECUTOR'))return;
 const ticket=++probeNodesVersion;
 probeNodesBusy=true;probeNodesError='';renderProbeNodes();
 try{
  const page=await bridge.api('/nodes?limit=50'+(after?'&after='+encodeURIComponent(after):''));
  if(ticket!==probeNodesVersion)return;
  const scope=bridge.session()?.nodeScope;
  const eligible=page.nodes.filter(node=>node.state==='HEALTHY'&&node.id!==page.localNodeId
   &&['CONTROLLER_WORKER','AGENT'].includes(node.role)&&(!scope||scope.includes(node.id)));
  probeNodes=after?[...probeNodes,...eligible]:eligible;
  if(!probeNodes.some(node=>node.id===probeNode))probeNode='';
  probeNodesNext=page.next;
 }catch(cause){
  if(ticket===probeNodesVersion)probeNodesError=cause.message;
 }finally{
  if(ticket===probeNodesVersion){probeNodesBusy=false;renderProbeNodes();}
 }
}
function explorerRouting(product,entry){
 const routing={formats:product.connectionCatalogFormats,preview:product.connectionExplorerPreview,
  roles:product.connectionExplorerRoles,gaussCatalog:product.connectionExplorer==='LOCAL_GAUSSDB'
   &&(entry.lastTest?.serverTopology==='DISTRIBUTED'||product.connectionExplorerPreview===false)};
 if(product.connectionExplorerRouting==='RATIS_EXECUTOR')
  Object.assign(routing,{nodes:probeNodes.map(node=>node.id),executor:probeNode});
 return routing;
}
function renderConnectionFilters(){
 const values=[...new Set([...Object.keys(names),...(catalog||[]).map(product=>product.id)])];
 values.sort((a,b)=>productLabel(a).localeCompare(productLabel(b)));
 const choices=[['',t('connectionAllProducts')],...values.map(id=>[id,productLabel(id)])];
 const signature=JSON.stringify(choices);
 if(signature===connectionFilterOptions)return;
 connectionFilterOptions=signature;
 const select=$('connection-filter-product'),value=select.value;
 select.replaceChildren(...choices.map(([id,label])=>{
  const option=text('option',label);option.value=id;return option;
 }));
 select.value=values.includes(value)?value:'';
}
function render(){
 const admin=bridge.can('ACCOUNT_ADMIN');
 $('connections-nav').textContent=t('connections');
 $('connections-nav').disabled=!admin&&!bridge.session?.()?.connectionStatusAvailable;
 document.querySelectorAll('[data-connections-i18n]').forEach(item=>item.textContent=t(item.dataset.connectionsI18n));
 if(!visible)return;
 renderConnectionFilters();
 renderProbeNodes();
 $('connection-create').classList.toggle('hidden',!admin);
 $('connection-status-access').classList.toggle('hidden',!admin);
 $('connection-reload').disabled=pending;
 $('connection-create').disabled=pending||!catalog?.length;
 $('connection-next').disabled=pending||!next;
 $('connection-first').disabled=pending||!connectionPages.length;
 $('connection-previous').disabled=pending||!connectionPages.length;
 $('connection-page-status').textContent=pending?'':t('listPage').replace('{page}',connectionPages.length+1).replace('{count}',entries.length);
 $('connection-redis-trademark').classList.toggle('hidden',!entries.some(entry=>['REDIS','REDIS_STREAMS'].includes(entry.product)));
 $('connection-message').textContent=error||(pending?t('pending'):entries.length?'':t(Object.keys(connectionFilters).length?'connectionNoMatch':admin?'connectionEmpty':'connectionStatusEmpty'));
 const root=$('connection-list');
 const focused=root.contains(document.activeElement)?document.activeElement:null;
 root.replaceChildren();
 for(const entry of entries){
  const card=text('article','','subscription-card');
  card.dataset.connectionCard=entry.id;
  const logo=brandMark(entry.product);if(logo)card.append(logo);
  const product=catalog?.find(row=>row.id===entry.product);
  const identityOnly=['LOCAL_IDENTITY','NATIVE_ENGINE_IDENTITY'].includes(product?.connectionProbe);
  if(product?.providerProblem)card.append(text('p',t(product.providerProblem),'subtle'));
  const roles=Array.isArray(entry.roles)?entry.roles:entry.roles?Object.keys(entry.roles):availableRoles(entry.product);
  const edit=text('button',t('connectionEdit'),'quiet');edit.type='button';edit.onclick=()=>openEditor(entry);
  edit.dataset.connectionAction='edit';
  const protocol=rabbitProtocol(entry.product);
  const productCaption=protocol?['RabbitMQ',rabbitProtocolLabel(protocol)]:[productLabel(entry.product)];
  card.append(text('strong',entry.name),text('p',[...productCaption,...roles.map(role=>t('connection_'+role))].join(' · ')),
   text('span',t(!admin&&entry.status==='UNTESTED'?'connectionStatusNotObserved':'connection_'+entry.status),'badge'));
  if(admin)card.append(text('code',entry.id),text('p',entry.endpoint,'route'));
  if(entry.archivedAt){
   const archiveState=text('div','','connection-archive-status');
   const time=text('time',new Date(entry.archivedAt).toLocaleString());time.dateTime=entry.archivedAt;
   archiveState.append(text('span',t('ARCHIVED'),'badge'),time);
   card.append(archiveState);
  }
  if(admin){
   const archive=text('button',t(entry.archivedAt?'connectionRestore':'connectionArchive'),'quiet');
   archive.dataset.connectionAction=entry.archivedAt?'restore':'archive';
   archive.type='button';archive.disabled=pending||archivingConnections.has(entry.id)||testing.has(entry.id);
   archive.onclick=()=>changeConnectionArchive(entry);
   card.append(entry.archivedAt?archive:edit);
   if(!entry.archivedAt)card.append(archive);
  }
  if(entry.product==='GAUSSDB'){
   const scope=product?.connectionExplorer==='LOCAL_GAUSSDB'?'connectionGaussCatalogScope':identityOnly?'connectionIdentityOnly':null;
   if(scope)card.append(text('p',t(scope),'subtle'));
  }
  if(entry.lastTest){
   const last=entry.lastTest;
   const code=last.code==='CONNECTION_REACHABLE'
    ?fileConnector(entry.product)?'mountedFileReachable':identityOnly?'connectionIdentityVerified':last.code:last.code;
   const evidence=text('p',[
    last.role?t('connection_'+last.role):t('connectionTestShared'),
    last.serverTopology?t('gaussTopology_'+last.serverTopology):null,
    `${t('connectionTestNode')} ${last.nodeId}`,
    `${t('connectionTestRevision')} ${last.revision}`,
    t('connectionTestObservedAt')
   ].join(' · ')+' ','subtle');
   const time=text('time',new Date(last.observedAt).toLocaleString());time.dateTime=last.observedAt;
   evidence.append(time);card.append(text('p',t(code),'subtle'),evidence);
   if(last.serverVersion)card.append(text('p',t('connectionDetectedVersion')+' · '+last.serverVersion,'subtle'));
  }
  if(!admin||entry.archivedAt){root.append(card);continue;}
  const batch=window.RivomeshConnectionBatch?.button(entry.id);
  if(batch){batch.dataset.connectionAction='batch';card.append(batch);}
  const browseCaption=explorerCaption(product);
  if(window.RivomeshConnectionExplorer&&browseCaption
    &&(!product.connectionExplorerRoles||roles.some(role=>product.connectionExplorerRoles.includes(role)))){
   const browse=text('button',t(browseCaption),'quiet');
   browse.dataset.connectionAction='browse';
   browse.type='button';browse.onclick=()=>window.RivomeshConnectionExplorer.open(entry,explorerRouting(product,entry));
   card.append(browse);
  }
  const sourceProbe=typeof product?.connectionProbe==='string'&&product.connectionProbe.startsWith('LOCAL_')
   &&product.connectionProbe.endsWith('_SOURCE');
  const testRoles=Array.isArray(product?.connectionProbeRoles)
   ?roles.filter(role=>product.connectionProbeRoles.includes(role))
   :identityOnly||['LOCAL_JDBC','LOCAL_DATA'].includes(product?.connectionProbe)?roles.length?roles:[null]
   :sourceProbe&&roles.includes('SOURCE')?['SOURCE']:[];
  if(testRoles.length){
   const inProgress=testing.get(entry.id);
   for(const role of testRoles){
    const label=identityOnly?'connectionTestIdentity':role==='SOURCE'?'connectionTestSource':role==='SINK'?'connectionTestSink':'connectionTest';
    const test=text('button',t(inProgress?.role===role?'connectionTesting':label),'quiet');
    test.dataset.connectionAction='test-'+(role||'shared');
    test.dataset.connectionTest=role||'shared';
    test.type='button';test.disabled=Boolean(inProgress);
    test.onclick=()=>testConnection(entry,role);card.append(test);
   }
   if(window.RivomeshConnectionMetrics){
    const trend=text('button',t('connectionHistory'),'quiet');
    trend.dataset.connectionAction='history';
    trend.type='button';trend.onclick=()=>openHistory(entry);card.append(trend);
   }
  }
  if(window.RivomeshConnectionReadiness&&catalog?.some(row=>row.id===entry.product&&row.connectionPreflight==='LOCAL_JDBC')){
   const actions=text('section','','detail-actions');
   for(const role of roles.filter(role=>role!=='SQL')){
    const check=text('button',t(role==='SOURCE'?'connectionCheckSource':'connectionCheckSink'),'quiet');
    check.type='button';check.dataset.connectionCheck=role;
    check.onclick=()=>window.RivomeshConnectionReadiness.open(entry,role);actions.append(check);
   }
   card.append(actions);
  }
  const nativeWorkspace=bridge.session()?.sqlWorkspaceAvailable&&window.RivomeshSqlWorkspace;
  if(nativeWorkspace&&(product?.nativeSql||product?.connectionCatalogFormats?.length)
     ||!nativeWorkspace&&window.RivomeshConnectionQueryWorkspace&&product?.connectionQuery==='LOCAL_SQL'){
   const query=text('button',t(nativeWorkspace?(['REDIS','MONGODB','HBASE','QDRANT'].includes(entry.product)?'dataWorkspaceButton':'query-workspace'):'connectionQueryWorkspace'),'quiet');query.type='button';
   query.dataset.connectionAction='query';
   query.onclick=()=>nativeWorkspace?window.RivomeshSqlWorkspace.open(entry):window.RivomeshConnectionQueryWorkspace.open(entry);
   card.append(query);
  }
  root.append(card);
 }
 replacementFor(focused)?.focus({preventScroll:true});
 if(dialog.open)setInputs();
}
function closeHistory(){
 if(!history)return;
 const {dialog,content}=history;
 history=null;window.RivomeshConnectionMetrics?.clear(content);dialog.close();dialog.remove();
}
function openHistory(connection){
 closeHistory();
 const dialog=text('dialog','','failure-review-dialog'),content=text('section'),range=text('select');
 for(const [days,label] of [[1,'connectionDay'],[7,'connectionWeek'],[30,'connectionMonth']]){
  const option=text('option',t(label));option.value=days;range.append(option);
 }
 range.value='7';
 range.setAttribute('aria-label',t('connectionHistory'));
 const close=text('button',t('connectionClose'),'quiet'),title=text('h2',t('connectionHistory')+' · '+connection.name);
 close.onclick=closeHistory;
 dialog.setAttribute('aria-label',title.textContent);
 dialog.addEventListener('cancel',event=>{event.preventDefault();closeHistory();});
 bridge.layoutDialog(dialog,title,close,[text('p',t('connectionHistoryNode'),'subtle'),range,content]);
 document.body.append(dialog);
 const current={dialog,content};
 history=current;
 bridge.showManagedDialog(dialog);
 let request=0;
 async function load(){
  const observed=++request;
  content.replaceChildren(text('p',t('pending'),'subtle'));
  try{
   const data=await bridge.api('/connections/'+encodeURIComponent(connection.id)+'/metrics?days='+range.value);
   if(history===current&&observed===request)
    window.RivomeshConnectionMetrics.render(content,data,{labelKey:'connectionLatency',quantity:'milliseconds',summary:true});
  }catch(error){
   if(history===current&&observed===request)content.replaceChildren(text('p',error.message,'callout warning'));
  }
 }
 range.onchange=load;load();
}
async function testConnection(entry,role){
 if(testing.has(entry.id)||!bridge.can('ACCOUNT_ADMIN'))return;
 const request=bridge.requestId();
 const executorNodeId=catalog?.some(product=>product.id===entry.product&&product.connectionProbeRouting==='RATIS_EXECUTOR')?probeNode:'';
 const attempt={role};testing.set(entry.id,attempt);render();
 try{
  const result=await bridge.api('/connections/'+encodeURIComponent(entry.id)+'/test',
   {method:'POST',headers:{'Content-Type':'application/json','X-Request-ID':request},
    body:JSON.stringify({expectedRevision:entry.revision,...(role?{role}:{}),...(executorNodeId?{executorNodeId}:{})})});
  if(testing.get(entry.id)!==attempt)return;
  if(result?.id!==entry.id||result.revision!==entry.revision||result.lastTest?.revision!==entry.revision
   ||role&&result.lastTest.role!==role||executorNodeId&&result.lastTest.nodeId!==executorNodeId)
   throw new Error(t('CONNECTION_TEST_SUPERSEDED'));
  entries=entries.map(row=>row.id===entry.id&&row.revision===entry.revision?result:row);
 }catch(cause){
  if(testing.get(entry.id)===attempt)bridge.notify(cause.message);
 }finally{
  if(testing.get(entry.id)===attempt){testing.delete(entry.id);render();}
 }
}
async function changeConnectionArchive(entry){
 if(!bridge.can('ACCOUNT_ADMIN')||archivingConnections.has(entry.id))return;
 archivingConnections.add(entry.id);error='';render();
 try{
  await bridge.api('/connections/'+encodeURIComponent(entry.id)+(entry.archivedAt?'/restore':'/archive'),{
   method:'POST',headers:{'Content-Type':'application/json','X-Request-ID':bridge.requestId()},
   body:JSON.stringify({expectedRevision:entry.revision})
  });
  await load();
 }catch(cause){error=cause.message;}
 finally{archivingConnections.delete(entry.id);render();}
}
async function load(after=connectionAfter,pages=connectionPages,filters=connectionFilters){
 const admin=bridge.can('ACCOUNT_ADMIN');
 if(!visible||pending||!admin&&!bridge.session?.()?.connectionStatusAvailable)return;
 const ticket=++pageGeneration;
 pending=true;error='';render();
 const query=new URLSearchParams({limit:'20',...filters});
 if(after)query.set('after',after);
 const route=admin?'/connections':'/connection-status';
 try{
  let [products,page]=await Promise.all([
   !admin||catalog?Promise.resolve(catalog):bridge.api('/connection-products'),
   bridge.api(route+'?'+query)
  ]);
  if(ticket!==pageGeneration)return;
  if(after&&!page.connections.length){
   query.delete('after');page=await bridge.api(route+'?'+query);
   if(ticket!==pageGeneration)return;
   after='';pages=[];
  }
  connectionAfter=after;connectionPages=pages;connectionFilters=filters;
  catalog=products;entries=page.connections;next=page.next;
  if(admin&&!after)void loadProbeNodes();
 }catch(cause){if(ticket===pageGeneration)error=cause.message;}
 finally{if(ticket===pageGeneration){pending=false;render();}}
}
function closeStatusAccess(){
 if(!statusDialog)return;
 const closing=statusDialog;statusDialog=null;closing.close();closing.remove();
}
async function openStatusAccess(){
 if(!bridge.can('ACCOUNT_ADMIN'))return;
 closeStatusAccess();
 const editor=text('dialog'),title=text('h2',t('connectionStatusAccess')),close=text('button','×','quiet');
 title.id='connection-status-access-title';editor.setAttribute('aria-labelledby',title.id);
 close.setAttribute('aria-label',t('connectionClose'));close.onclick=closeStatusAccess;
 const account=document.createElement('select'),ids=document.createElement('textarea');
 ids.rows=6;ids.maxLength=13000;ids.disabled=true;account.disabled=true;
 const accountLabel=text('label',t('connectionStatusAccount')),idsLabel=text('label',t('connectionStatusIds'));
 accountLabel.append(account);idsLabel.append(ids);
 const feedback=text('p',t('pending'),'subtle');feedback.setAttribute('role','status');
 const save=text('button',t('connectionStatusSave'),'primary');save.type='button';save.disabled=true;
 const footer=text('div');footer.append(save);
 bridge.layoutDialog(editor,title,close,[accountLabel,idsLabel,text('p',t('connectionStatusHelp'),'subtle'),feedback],footer);
 editor.addEventListener('cancel',event=>{event.preventDefault();closeStatusAccess();});
 document.body.append(editor);statusDialog=editor;bridge.showManagedDialog(editor);
 let revision=null,version=0;
 const active=()=>statusDialog===editor;
 const route=()=>'/connection-access/'+encodeURIComponent(account.value);
 async function read(){
  const current=++version;
  ids.value='';ids.disabled=true;save.disabled=true;feedback.textContent=t('pending');
  try{
   const value=await bridge.api(route());
   if(!active()||current!==version)return;
   revision=value.revision;ids.value=value.connections.join('\n');ids.disabled=false;save.disabled=false;feedback.textContent='';
  }catch(cause){if(active()&&current===version)feedback.textContent=cause.message;}
 }
 save.onclick=async()=>{
  if(save.disabled)return;
  account.disabled=true;ids.disabled=true;save.disabled=true;feedback.textContent=t('pending');
  const connections=ids.value.split(/[\s,]+/).filter(Boolean);
  try{
   const result=await bridge.api(route(),{method:'PUT',headers:{'Content-Type':'application/json','X-Request-ID':bridge.requestId()},
    body:JSON.stringify({expectedRevision:revision,connections})});
   if(!active())return;
   revision=result.revision;ids.value=result.connections.join('\n');feedback.textContent=t('connectionStatusSaved');
  }catch(cause){if(active())feedback.textContent=cause.message;}
  finally{if(active()){account.disabled=false;ids.disabled=false;save.disabled=false;}}
 };
 account.onchange=read;
 try{
  const page=await bridge.api('/accounts');
  if(!active())return;
  const readers=(page.users||[]).filter(user=>user.enabled&&!user.deleted&&user.role!=='ADMIN');
  for(const reader of readers){const option=text('option',reader.id);option.value=reader.id;account.append(option);}
  if(!readers.length){feedback.textContent=t('connectionStatusNoAccounts');return;}
  account.disabled=false;await read();
 }catch(cause){if(active())feedback.textContent=cause.message;}
}
function closeEditor(){
 editorGeneration++;saving=false;selected=null;wizardEditor=null;sourceRepairEditor=null;form.reset();
 $('connection-error').textContent='';if(dialog.open)dialog.close();
}
function openEditor(entry=null,fromWizard=null,sourceRepair=null){
 if(!bridge.can('ACCOUNT_ADMIN')||!catalog?.length)return;
 closeEditor();
 selected=entry;
 wizardEditor=fromWizard;
 sourceRepairEditor=sourceRepair;
 const products=new Set(catalog.filter(row=>!row.providerProblem).map(row=>row.id));
 const slotProduct=sourceRepair?'GAUSSDB':fromWizard?.slot.product;
 const editorProduct=slotProduct==='RABBITMQ_QUEUE'&&products.has('RABBITMQ')?'RABBITMQ':slotProduct;
 if(products.has('RABBITMQ'))products.delete('RABBITMQ_QUEUE');
 if(entry?.product==='RABBITMQ_QUEUE')products.delete('RABBITMQ');
 if(entry)products.add(entry.product);
 fields.product.replaceChildren(...[...products].map(id=>{
  const option=text('option',productLabel(id));option.value=id;return option;
 }));
 fields.connectionId.value=entry?.id||'';fields.connectionId.readOnly=Boolean(entry);
 fields.name.value=entry?.name||'';fields.product.value=entry?.product||editorProduct||catalog[0].id;
 fields.username.value=entry?.username||'';fields.endpoint.value=entry?.endpoint||sourceRepair?.endpoint||'';
 $('connection-clear-label').classList.toggle('hidden',entry?.credentialConfigured!==true);
 setRoleValues(entry);
 if(sourceRepair)roleForms.find(group=>group.dataset.connectionRole==='SOURCE')
  .querySelector('[data-role-value="database"]').value=sourceRepair.database||'';
 bridge.showManagedDialog(dialog);
 fields.name.focus({preventScroll:true});
}
async function openSourceRepair(endpoint,database,active,onSaved){
 if(!bridge.can('ACCOUNT_ADMIN'))return;
 const products=catalog??await bridge.api('/connection-products');
 if(!active()||!bridge.can('ACCOUNT_ADMIN'))return;
 catalog=products;
 if(!availableRoles('GAUSSDB').includes('SOURCE'))throw new Error(t('CONNECTION_ROLE_UNAVAILABLE'));
 openEditor(null,null,{endpoint,database,onSaved});
}
form.onsubmit=async event=>{
 event.preventDefault();
 if(saving||!bridge.can('ACCOUNT_ADMIN'))return;
 const ticket=editorGeneration,prior=selected,fromWizard=wizardEditor,sourceRepair=sourceRepairEditor;
 const body={name:fields.name.value,endpoint:fields.endpoint.value,username:fileConnector(fields.product.value)?'':fields.username.value,
  ...(prior?{expectedRevision:prior.revision}:{id:fields.connectionId.value,product:fields.product.value})};
 body.roles={};
 for(const group of roleForms){
  const role=group.dataset.connectionRole;
  if(!group.querySelector('[data-role-enabled]').checked||group.classList.contains('hidden'))continue;
  const config={};
  for(const input of group.querySelectorAll('[data-role-value]')){
   if(input.disabled)continue;
   const key=input.dataset.roleValue,value=key==='credential'?input.value:input.value.trim();
   if(value)config[key]=value;
   else if(key!=='credential'&&prior?.roles?.[role]?.[key]!=null)config[key]=null;
  }
  if(group.querySelector('[data-role-clear]').checked)config.credential=null;
  if(fields.product.value==='KAFKA'){
   const fields=kafkaFields[role],protocol=fields.securityProtocol.value;
   if(protocol){
    const brokers=fields.additionalBootstrapServers.value.trim();
    config.kafka={additionalBootstrapServers:brokers?brokers.split(',').map(value=>value.trim()):[],
     securityProtocol:protocol,
     saslMechanism:fields.saslMechanism.disabled?'PLAIN':fields.saslMechanism.value,
     tlsTrustCertsFilePath:fields.tlsTrustCertsFilePath.disabled?null:fields.tlsTrustCertsFilePath.value.trim()||null};
   }else if(prior?.roles?.[role]?.kafka)config.kafka=null;
  }
  if(role==='SOURCE'&&fields.product.value==='MYSQL'){
   const members=mysqlGroupInput.value.trim();
   if(members)config.mysqlGroup={additionalMembers:members.split(',').map(value=>value.trim())};
   else if(prior?.roles?.SOURCE?.mysqlGroup)config.mysqlGroup=null;
  }
  if(role==='SOURCE'&&fields.product.value==='NATS_JETSTREAM'){
   const candidates=natsSourceInput.value.trim();
   config.natsJetStream={endpoints:candidates?candidates.split(',').map(value=>value.trim()):[]};
  }
  if(role==='SOURCE'&&fields.product.value==='PULSAR'){
   config.pulsar={};
   for(const [key,input] of Object.entries(pulsarSourceFields))config.pulsar[key]=input.value.trim()||null;
  }
  const brokerProfile=role==='SOURCE'?savedBrokerProfiles[fields.product.value==='RABBITMQ'
   ?'RABBITMQ_QUEUE':fields.product.value]:null;
  if(brokerProfile?.key){
   config[brokerProfile.key]={};
   for(const [key,,list,input] of brokerProfile.fields){
    const value=input.value.trim();
    config[brokerProfile.key][key]=list?(value?value.split(',').map(item=>item.trim()):[]):value;
   }
  }
  body.roles[role]=config;
 }
 if(!Object.keys(body.roles).length){
  $('connection-error').textContent=t('CONNECTION_ROLES_INVALID');return;
 }
 if(!fileConnector(fields.product.value)){
  if(fields.clearCredential.checked)body.credential=null;
  else if(fields.credential.value)body.credential=fields.credential.value;
 }
 saving=true;setInputs();$('connection-error').textContent='';
 try{
  const saved=await bridge.api(prior?'/connections/'+encodeURIComponent(prior.id):'/connections',
   {method:prior?'PUT':'POST',headers:{'Content-Type':'application/json','X-Request-ID':bridge.requestId()},
    body:JSON.stringify(body)});
  if(ticket!==editorGeneration)return;
  closeEditor();bridge.notify(t('connectionSaved'));
  sourceRepair?.onSaved(saved);
  if(fromWizard&&wizard===fromWizard.state&&wizard.slots.get(fromWizard.slot.key)===fromWizard.slot
   &&saved?.id===body.id&&saved.product===body.product&&saved.revision&&Object.hasOwn(saved.roles||{},fromWizard.role)){
   wizard.entries=[...wizard.entries.filter(row=>row.id!==saved.id),saved];
   selectWizardConnection(fromWizard.slot,saved);
   syncWizard();
   fromWizard.slot.label.querySelector('select').focus();
  }
  await load();
 }catch(cause){
  if(ticket===editorGeneration){saving=false;setInputs();$('connection-error').textContent=cause.message;}
 }
};
fields.product.onchange=()=>setRoleValues(null);
for(const group of roleForms){
 group.querySelector('[data-role-enabled]').onchange=setInputs;
 group.querySelector('[data-role-clear]').onchange=setInputs;
}
$('connection-create').onclick=()=>openEditor();
$('connection-status-access').onclick=openStatusAccess;
$('connection-close').onclick=closeEditor;
$('connection-cancel').onclick=closeEditor;
dialog.addEventListener('cancel',event=>{event.preventDefault();closeEditor();});
$('connection-reload').onclick=()=>load();
$('connection-next').onclick=()=>{if(next)load(next,[...connectionPages,connectionAfter]);};
$('connection-first').onclick=()=>load('',[]);
$('connection-previous').onclick=()=>{if(connectionPages.length)load(connectionPages.at(-1),connectionPages.slice(0,-1));};
connectionFilterForm.onsubmit=event=>{
 event.preventDefault();
 const fields=connectionFilterForm.elements,filters={};
 for(const name of ['q','product','role','status','archive']){
  const value=fields[name].value.trim();
  if(value&&(name!=='archive'||value!=='ACTIVE'))filters[name]=value;
 }
 void load('',[],filters);
};
$('connection-clear-filter').onclick=()=>{
 connectionFilterForm.reset();void load('',[],{});
 connectionFilterForm.elements.q.focus();
};
const probeSelector=$('connection-probe-executor');
if(probeSelector){
 probeSelector.onchange=()=>{probeNode=probeSelector.value;};
 $('connection-probe-next').onclick=()=>{if(probeNodesNext)loadProbeNodes(probeNodesNext);};
}
function setVisible(value){
 if(value===visible)return;
 visible=value;
 if(value)load();else{closeEditor();closeStatusAccess();window.RivomeshConnectionReadiness?.close();window.RivomeshConnectionQueryWorkspace?.close();}
}
function beginWizard(){
 endWizard();
 wizard={entries:[],next:null,loading:false,error:'',slots:new Map(),sourceTables:[]};
 if(bridge.can('ACCOUNT_ADMIN'))void loadWizardConnections();
 else syncWizard();
}
function endWizard(){
 if(!wizard)return;
 if(wizardEditor?.state===wizard)closeEditor();
 for(const slot of wizard.slots.values())showWizardInputs(slot);
 wizard=null;
 window.RivomeshConnectionExplorer?.closeInvalidPicker();
 $('wizard-source-connections').replaceChildren();
 $('wizard-target-connection').replaceChildren();
 $('wizard-journal-connection').replaceChildren();
}
function removeWizardSlot(key){
 const selected=wizard.slots.get(key);
 if(!selected)return;
 showWizardInputs(selected);
 if(key==='source'){
  wizard.sourceTables=[];
  for(const field of sourceCatalogFields(selected.product).filter(Boolean)){
   setupSourceCatalogField(field,false);
   field.value='';
  }
 }
 selected.group.remove();wizard.slots.delete(key);
}
function showWizardInputs(slot){
 for(const control of slot.controls){
  control.readOnly=true;
  control.closest('label')?.classList.add('wizard-connection-hidden');
 }
}
function slot(container,key,product,label,controls,fill,idField){
 const prior=wizard.slots.get(key);
 if(prior&&prior.product===product){
  refreshWizardSlot(prior);
  return;
 }
 removeWizardSlot(key);
 const caption=text('span',t(label)),group=text('div'),controlLabel=text('label');
 controlLabel.append(caption);group.append(controlLabel);
 const selection={key,group,label:controlLabel,caption,labelKey:label,product,controls,fill,idField,definition:null};
 wizard.slots.set(key,selection);
 container.append(group);container.classList.remove('hidden');
 refreshWizardSlot(selection);
}
function refreshWizardSlot(slot){
 slot.caption.textContent=t(slot.labelKey);
 const role=slot.idField?'SINK':'SOURCE';
 const choices=wizard.entries.filter(row=>(row.product===slot.product
   ||rabbitProtocol(slot.product)==='AMQP'&&rabbitProtocol(row.product)==='AMQP')
  &&(!row.roles||Object.hasOwn(row.roles,role)));
 const select=slot.label.querySelector('select')||text('select');
 const hint=text('option',t('connectionChooseSaved'));
 hint.value='';hint.disabled=true;
 select.replaceChildren(hint);
 for(const connection of choices){
  const option=text('option',connection.name+' · '+connection.id);option.value=connection.id;select.append(option);
 }
 select.required=true;
 select.value=slot.definition?.id??'';
 showWizardInputs(slot);
 select.onchange=()=>{
  if(!select.isConnected||wizard?.slots.get(slot.key)!==slot)return;
  selectWizardConnection(slot,choices.find(connection=>connection.id===select.value)||null);
  wizardSourceValid();
  syncWizardChooser(slot);
  if(slot.key==='source'){renderWizardSourceVersion();loadWizardGaussSource();}
  syncWizardRouteChoosers();
  window.RivomeshConnectionExplorer?.closeInvalidPicker();
 };
 if(!select.isConnected)slot.label.append(select);
 let create=slot.group.querySelector('[data-wizard-create-connection]');
 if(bridge.can('ACCOUNT_ADMIN')&&catalog?.some(product=>product.id===slot.product)&&availableRoles(slot.product).includes(role)){
  if(!create){
   create=text('button','','quiet');create.type='button';create.dataset.wizardCreateConnection='';
   slot.group.append(create);
  }
  create.textContent=t('connectionCreate');
  create.onclick=()=>openEditor(null,{state:wizard,slot,role});
 }else create?.remove();
 slot.group.querySelector('[data-wizard-catalog-status]')?.remove();
 if(wizard.loading||wizard.error||wizard.next){
  const status=text('div');status.dataset.wizardCatalogStatus='';
  if(wizard.loading)status.append(text('p',t('pending'),'subtle'));
  if(wizard.error)status.append(text('p',wizard.error,'error'));
  if(!wizard.loading){
   const load=text('button',t(wizard.error?'connectionWizardRetry':'connectionWizardMore'),'quiet');
   load.type='button';load.onclick=()=>loadWizardConnections(wizard.next);status.append(load);
  }
  slot.group.append(status);
 }
 syncWizardChooser(slot);
}
function selectWizardConnection(slot,definition){
 if(slot.key==='source'&&slot.definition&&(slot.definition.id!==definition?.id||slot.definition.revision!==definition?.revision)){
  wizard.sourceTables=[];
  for(const field of sourceCatalogFields(slot.product).filter(Boolean))field.value='';
  renderSourceScope();
 }
 slot.definition=definition;
 showWizardInputs(slot);
 if(definition)slot.fill(definition);
}

async function loadWizardConnections(after=null){
 const state=wizard;
 if(!state||state.loading)return;
 state.loading=true;state.error='';syncWizard();
 try{
  const products=catalog?Promise.resolve(catalog):bridge.api('/connection-products').catch(()=>null);
  const [page,profiles]=await Promise.all([bridge.api('/connections?limit=50'+(after?'&after='+encodeURIComponent(after):'')),products]);
  if(wizard===state){
   const fetched=Array.isArray(page.connections)?page.connections:[];
   state.entries=after?[...new Map([...state.entries,...fetched].map(row=>[row.id,row])).values()]:fetched;
   state.next=page.next||null;
   if(!catalog&&Array.isArray(profiles)){
    catalog=profiles;
    if(providedTargetProducts().length)document.dispatchEvent(new Event('rivomesh-connector-catalog'));
   }
   if(catalog?.some(product=>product.connectionExplorerRouting==='RATIS_EXECUTOR'))void loadProbeNodes();
  }
 }catch(error){if(wizard===state)state.error=error.message;}
 finally{if(wizard===state){state.loading=false;syncWizard();wizardSourceValid();}}
}
function pickProfile(slot,role){
 if(!slot?.definition?.revision||!Object.hasOwn(slot.definition.roles||{},role)||!bridge.can('ACCOUNT_ADMIN')||
  !bridge.can('TASK_CREATE')||!window.RivomeshConnectionExplorer)return null;
 const product=catalog?.find(row=>row.id===slot.product);
 return explorerCaption(product)&&(!product.connectionExplorerRoles||product.connectionExplorerRoles.includes(role))?product:null;
}
function pickWizardObject(slot,role,anchor,updates,help,multiple){
 const state=wizard,definition=slot.definition,product=pickProfile(slot,role);
 const current=()=>wizard===state&&state?.slots.get(slot.key)===slot&&slot.definition===definition&&anchor.isConnected&&
  !anchor.closest('.form-step')?.classList.contains('hidden')&&
  $('create-dialog').open&&bridge.can('TASK_CREATE')&&bridge.can('ACCOUNT_ADMIN');
 if(product&&current())window.RivomeshConnectionExplorer.open(definition,explorerRouting(product,definition),{role,current,updates,help,...multiple});
}
function installPicker(container,caption,select,attribute='data-wizard-object-picker'){
 let button=container.querySelector(':scope > ['+attribute+']');
 if(!caption){button?.remove();return;}
 if(!button){
  button=text('button','','quiet');button.type='button';button.setAttribute(attribute,'');
  container.append(button);
 }
 button.textContent=t(caption);button.onclick=()=>select(button);
}
const validObject=value=>typeof value==='string'&&value.length>0&&value.trim()===value&&!value.includes('\0');
const splitValues=(input,separator)=>input.value.split(separator).map(value=>value.trim()).filter(Boolean);
function extendValues(input,value,separator,distinct=value=>value){
 const values=splitValues(input,separator);
 return values.some(prior=>distinct(prior)===distinct(value))?input.value:[...values,value].join(separator===','?', ':'\n');
}
const relationalSourceCatalogs=new Set(['LOCAL_JDBC','LOCAL_GAUSSDB','LOCAL_DORIS','LOCAL_CLICKHOUSE','LOCAL_GBASE8C','LOCAL_GBASE8S','LOCAL_GBASE8A','LOCAL_HIVE','LOCAL_STARROCKS','LOCAL_MONGODB','LOCAL_HBASE','LOCAL_OPENSEARCH','LOCAL_QDRANT','LOCAL_APACHE_AGE','LOCAL_PARQUET','LOCAL_MOUNTED_FILES','LOCAL_NATIVE_SNAPSHOT']);
const catalogSnapshotProducts=new Set(['POLARDB','MARIADB','PERCONA_SERVER','TIDB','OCEANBASE','DORIS','CLICKHOUSE','GBASE_8A','HIVE','STARROCKS','MONGODB','HBASE','OPENSEARCH','QDRANT','APACHE_AGE','PARQUET']);
const isCatalogSnapshot=product=>catalogSnapshotProducts.has(product)||Boolean(fileConnector(product)?.available);
const usesCatalogScope=product=>product==='MYSQL'||isCatalogSnapshot(product);
const sourceDatabaseField=(f,product)=>isCatalogSnapshot(product)?f.catalogSourceDatabases:f.sourceDatabase;
function sourceCatalogFields(product){
 const f=$('create-form').elements;
 if(usesCatalogScope(product))return [null,sourceDatabaseField(f,product)];
 if(['POSTGRESQL','OPENGAUSS','GAUSSDB','IBM_DB2','KINGBASE','DM','GBASE_8C','GBASE_8S','GREENPLUM','CLOUDBERRY','SAP_HANA'].includes(product))return [f.pgDatabase,f.pgSchemas];
 if(product==='ORACLE')return [f.oraclePdb,f.oracleTables];
 if(product==='SQLSERVER')return [f.sqlServerDatabase,f.sqlServerTables,f.sqlServerFence];
 return [];
}
function setupSourceCatalogField(field,selectOnly){
 const label=field.closest('label');
 field.readOnly=selectOnly;
 if(field.dataset.wizardPlaceholder===undefined)field.dataset.wizardPlaceholder=field.placeholder;
 field.placeholder=selectOnly?t('wizardPickSourceValue'):field.dataset.wizardPlaceholder;
 if(field.name==='catalogSourceDatabases'){
  const caption=label.querySelector('span');
  const product=$('create-form').elements.sourceType.value;
  caption.dataset.i18n=fileConnector(product)?'mountedFileSelected':product==='OPENSEARCH'?'openSearchSelectedIndices':product==='QDRANT'?'qdrantSelectedCollections':product==='APACHE_AGE'?'ageSelectedGraphs':product==='PARQUET'?'parquetSelectedFiles':product==='HBASE'?'hbaseSourceNamespaces':'wizardSelectedSourceDatabases';
  caption.textContent=t(caption.dataset.i18n);
 }
 if(field.name==='pgSchemas'){
  const caption=label.querySelector('span');
  caption.dataset.i18n=selectOnly?'wizardSelectedSourceSchemas':'pgSchemas';
  caption.textContent=t(caption.dataset.i18n);
 }
 if(!selectOnly)installPicker(label,null);
}
function syncSourceCatalogPickers(slot,profile){
 const [database,objects,fence]=sourceCatalogFields(slot.product);
 if(!objects)return;
 const f=$('create-form').elements;
 const listed=catalog?.find(entry=>entry.id===slot.product);
 const useCatalog=slot.product==='GAUSSDB'||relationalSourceCatalogs.has(listed?.connectionExplorer)
  &&(!listed.connectionExplorerRoles||listed.connectionExplorerRoles.includes('SOURCE'));
 const tableMode=usesTableScope(slot.product)&&f.sourceScope.value==='TABLES';
 const tableList=tableMode||['ORACLE','SQLSERVER'].includes(slot.product);
 const entireDatabase=slot.product==='GAUSSDB'&&f.sourceScope.value==='DATABASE';
 if(objects.name==='pgSchemas')objects.closest('label').hidden=entireDatabase;
 for(const field of [database,objects,fence].filter(Boolean))setupSourceCatalogField(field,useCatalog);
 if(database)installPicker(database.closest('label'),useCatalog?'wizardChooseSourceDatabase':null,
  button=>pickSource(slot,button,database));
 const caption=fileConnector(slot.product)?'mountedFileSelected':tableList?'wizardChooseSourceTables':database?'wizardChooseSourceSchema':'wizardChooseSourceDatabase';
 installPicker(objects.closest('label'),useCatalog&&!entireDatabase?caption:null,button=>pickSource(slot,button,objects));
 if(fence)installPicker(fence.closest('label'),useCatalog?'wizardChooseFence':null,button=>pickSource(slot,button,fence));
 for(const field of [database,objects,fence].filter(Boolean)){
  const button=field.closest('label').querySelector('[data-wizard-object-picker]');
  if(button)button.disabled=!profile||Boolean(database&&field!==database&&!database.value.trim()&&!tableMode);
 }
}
function sourceSelection(product,kind,scope,item,route=null){
 const f=$('create-form').elements;
 if(!validObject(item.name))return null;
 if(route){
  if(kind!=='TABLE'||!baseTable(item,product))return null;
  const namespace=sourceTableNamespace(product,scope);
  const included=usesCatalogScope(product)?splitValues(sourceDatabaseField(f,product),',').includes(namespace)
   :['POSTGRESQL','OPENGAUSS','GAUSSDB','IBM_DB2','KINGBASE','DM','GBASE_8C','GBASE_8S','GREENPLUM','CLOUDBERRY','SAP_HANA'].includes(product)?f.pgDatabase.value.trim()===scope.catalog&&splitValues(f.pgSchemas,',').includes(namespace)
   :product==='ORACLE'?f.oraclePdb.value.trim()===scope.catalog&&splitValues(f.oracleTables,/[,\n]/).includes(namespace+'.'+scope.table)
   :f.sqlServerDatabase.value.trim()===scope.catalog&&splitValues(f.sqlServerTables,/[,\n]/).includes(namespace+'.'+scope.table);
  return included?[[route.querySelector('[data-field=sourceDatabase]'),namespace],
   [route.querySelector('[data-field=sourceTable]'),scope.table]]:null;
 }
 const listName=value=>validObject(value)&&!/[\r\n,]/.test(value);
 if(usesCatalogScope(product)){
  const database=sourceDatabaseField(f,product);
  return kind==='CATALOG'&&listName(item.name)?[[database,extendValues(database,item.name,',')]]:null;
 }
 const database={POSTGRESQL:f.pgDatabase,OPENGAUSS:f.pgDatabase,GAUSSDB:f.pgDatabase,IBM_DB2:f.pgDatabase,KINGBASE:f.pgDatabase,DM:f.pgDatabase,ORACLE:f.oraclePdb,SQLSERVER:f.sqlServerDatabase}[product];
 if(!database||!validObject(scope.catalog))return null;
 if(kind==='CATALOG'){
  if(product==='ORACLE'&&!/^[A-Z][A-Z0-9_]{0,127}$/.test(scope.catalog))return null;
  return [[database,scope.catalog]];
 }
 if(database.value.trim()&&database.value.trim()!==scope.catalog)return null;
 if(['POSTGRESQL','OPENGAUSS','GAUSSDB','IBM_DB2','KINGBASE','DM','GBASE_8C','GBASE_8S','GREENPLUM','CLOUDBERRY','SAP_HANA'].includes(product))return kind==='SCHEMA'&&listName(scope.schema)
  ?[[database,scope.catalog],[f.pgSchemas,extendValues(f.pgSchemas,scope.schema,',')]]:null;
 if(kind!=='TABLE'||!baseTable(item,product))return null;
 const name=scope.schema+'.'+scope.table,oracle=product==='ORACLE',names=oracle?f.oracleTables:f.sqlServerTables;
 const pattern=oracle?/^[A-Z][A-Z0-9_]{0,127}\.[A-Z][A-Z0-9_]{0,127}$/:/^[A-Za-z_][A-Za-z0-9_]{0,127}\.[A-Za-z_][A-Za-z0-9_]{0,127}$/;
 if(!pattern.test(name)||oracle&&!/^[A-Z][A-Z0-9_]{0,127}$/.test(scope.catalog)||
  !oracle&&name.toLowerCase()===f.sqlServerFence.value.trim().toLowerCase())return null;
 const value=extendValues(names,name,/[,\n]/,oracle?undefined:name=>name.toLowerCase());
 return value.split(/[,\n]/).filter(value=>value.trim()).length<=200?[[database,scope.catalog],[names,value]]:null;
}
const configurableTableScope=new Set([...catalogSnapshotProducts,'MYSQL','POSTGRESQL','OPENGAUSS','GAUSSDB','IBM_DB2','KINGBASE','DM','GBASE_8C','GBASE_8S','GREENPLUM','CLOUDBERRY','SAP_HANA']);
const usesTableScope=product=>configurableTableScope.has(product)||Boolean(fileConnector(product)?.available);
const catalogNamespaces=new Set([...catalogSnapshotProducts,'MYSQL','OCEANBASE','HIVE','GBASE_8A','GBASE_8S']);
const baseTable=(item,product)=>product==='CLICKHOUSE'?/MergeTree$/.test(item.type||''):['BASE TABLE','TABLE','PARTITIONED TABLE'].includes(item.type);
function sourceTableNamespace(product,scope){return usesCatalogScope(product)?scope.catalog:scope.schema;}
function wizardSelectedTables(){
 const f=$('create-form').elements;
 if(gaussBulkSource()){
  const resolved=wizard?.gaussScope;
  return resolved?.key===gaussScopeKey()?resolved.tables||null:null;
 }
 if(!usesTableScope(f.sourceType.value)||f.sourceScope.value!=='TABLES')return null;
 const tables=new Map();
 for(const {scope,item} of wizard?.sourceTables||[]){
  const name=sourceTableNamespace(f.sourceType.value,scope);
  if(!tables.has(name))tables.set(name,[]);
  tables.get(name).push(item.name);
 }
 return Object.fromEntries(tables);
}
function renderSourceScope(){
 const f=$('create-form').elements;
 const allowed=usesTableScope(f.sourceType.value);
 const wholeScope=f.sourceScope.querySelector('option[value="NAMESPACE"]');
 wholeScope.dataset.i18n=f.sourceType.value==='APACHE_AGE'?'ageSelectedGraphs':isCatalogSnapshot(f.sourceType.value)?'wizardWholeSourceDatabase':'wizardScopeNamespace';
 wholeScope.textContent=t(wholeScope.dataset.i18n);
 const tablesOnly=Boolean(fileConnector(f.sourceType.value))||['MONGODB','HBASE','OPENSEARCH','QDRANT','PARQUET'].includes(f.sourceType.value);
 wholeScope.hidden=tablesOnly;
 wholeScope.disabled=tablesOnly;
 if(tablesOnly)f.sourceScope.value='TABLES';
 $('wizard-source-scope').hidden=!allowed;
 f.sourceScope.disabled=!allowed;
 const summary=$('wizard-source-tables');
 const tables=wizardSelectedTables();
 summary.hidden=tables===null&&!gaussBulkSource();
 if(gaussBulkSource()){
  summary.textContent=tables?t('gaussScopeTableCount')+' · '+Object.values(tables).reduce((total,names)=>total+names.length,0):t('gaussScopeResolve');
  return;
 }
 summary.textContent=tables?Object.entries(tables).flatMap(([schema,names])=>names.map(name=>schema+'.'+name)).join(' · ')||t('wizardScopeChooseTables'):'';
}
function pickSource(slot,anchor,field=null){
 const f=$('create-form').elements,product=slot.product;
 const [database,objects,fence]=sourceCatalogFields(product);
 if(product==='GAUSSDB'&&f.sourceScope.value==='DATABASE')field=database;
 const tableMode=usesTableScope(product)&&f.sourceScope.value==='TABLES';
 if(!objects)return;
 const selectedCatalog=database?.value.trim();
 const scope=field&&field!==database&&selectedCatalog?{catalog:selectedCatalog}:undefined;
 function updateCatalog(catalogName){
  if(!database||database.value===catalogName)return;
  if(database.value){
   wizard.sourceTables=[];
   objects.value='';
   if(fence)fence.value='';
  }
  database.value=catalogName;
  syncSourceCatalogPickers(slot,pickProfile(slot,'SOURCE'));
  renderSourceScope();
 }
 if(database&&field===database){
  pickWizardObject(slot,'SOURCE',anchor,(kind,scope,item)=>
   kind==='CATALOG'&&sourceSelection(product,kind,scope,item)?[[database,scope.catalog]]:null,
   null,{onChoose:(_kind,scope)=>{updateCatalog(scope.catalog);return anchor;}});
  return;
 }
 if(fence&&field===fence){
  pickWizardObject(slot,'SOURCE',anchor,(kind,scope,item)=>{
   const name=scope.schema+'.'+scope.table;
   return kind==='TABLE'&&baseTable(item)&&scope.catalog===selectedCatalog
    &&/^[A-Za-z_][A-Za-z0-9_]{0,127}\.[A-Za-z_][A-Za-z0-9_]{0,127}$/.test(name)
    &&!splitValues(objects,/[\n,]/).some(value=>value.toLowerCase()===name.toLowerCase())?[[fence,name]]:null;
  },null,{scope});
  return;
 }
 const directList=field===objects;
 const objectKind=usesCatalogScope(product)?'CATALOG': ['ORACLE','SQLSERVER'].includes(product)?'TABLE':'SCHEMA';
 const eligible=entry=>{
  if(!tableMode)return (!directList||entry.kind===objectKind)&&Boolean(sourceSelection(product,entry.kind,entry.scope,entry.item));
  const namespace=sourceTableNamespace(product,entry.scope);
  return entry.kind==='TABLE'&&baseTable(entry.item,product)&&validObject(entry.item.name)&&validObject(namespace)
   &&!/[\r\n,]/.test(namespace)&&(!selectedCatalog||selectedCatalog===entry.scope.catalog);
 };
 let selections=tableMode?wizard.sourceTables:[];
 if(directList&&!tableMode){
  const names=splitValues(objects,objectKind==='TABLE'?/[\n,]/:',');
  selections=names.map(name=>{
   if(objectKind==='CATALOG')return {kind:objectKind,scope:{catalog:name},item:{name}};
   const [schema,table]=objectKind==='TABLE'?name.split('.'):[name,null];
   return {kind:objectKind,scope:{catalog:selectedCatalog,schema,...(table?{table}:{})},
    item:{name:table||schema,type:table?'TABLE':null}};
  });
 }
 const selected=selections.map(entry=>[JSON.stringify([entry.kind,entry.scope]),entry]);
 pickWizardObject(slot,'SOURCE',anchor,null,tableMode&&product==='POSTGRESQL'?'wizardPublicationMatch':null,{
  scope,eligible,selected,allowEmpty:directList,selectionKind:tableMode?'TABLE':objectKind,apply:entries=>{
  if(!entries.length&&!directList)return 'wizardEmptySourceChoice';
  if(database&&new Set(entries.map(entry=>entry.scope.catalog)).size>1)return 'wizardSourceSingleCatalog';
  if(entries.some(entry=>!eligible(entry)))return 'wizardSelectSourceScope';
  if(tableMode){
   if(entries.length)updateCatalog(entries[0].scope.catalog);
   wizard.sourceTables=entries;
   objects.value=[...new Set(entries.map(entry=>sourceTableNamespace(product,entry.scope)))].join(', ');
  }else{
   if(database&&entries.length)updateCatalog(entries[0].scope.catalog);
   if(directList)objects.value='';
   for(const {kind,scope,item} of entries){
    const updates=sourceSelection(product,kind,scope,item);
    if(updates)for(const [input,value] of updates)input.value=value;
   }
  }
  objects.dispatchEvent(new Event('input',{bubbles:true}));
  renderSourceScope();
  return directList||tableMode?anchor:objects;
 }});
}
function targetNamespace(product,kind,scope){
 if(catalogNamespaces.has(product))return kind==='CATALOG'?scope.catalog:null;
 return kind==='SCHEMA'?scope.schema:null;
}
function targetMappingFields(slot){
 const card=slot.key instanceof HTMLElement?slot.key:null;
 const f=$('create-form').elements;
 return card?[...card.querySelectorAll('.mapping-fields input')]
  :[f.targetSchema,...$('first-extra-mappings').querySelectorAll('input')];
}
function targetUsesExisting(slot){
 const policy=slot.key instanceof HTMLElement?slot.key.querySelector('[data-field=businessStructurePolicy]')
  :$('create-form').elements.businessStructurePolicy;
 return !policy.disabled&&policy.value==='USE_EXISTING';
}
function installTargetNamespacePicker(slot,field,profile,existing=false){
 const caption=catalogNamespaces.has(slot.product)?'wizardChooseDatabase':'wizardChooseSchema';
 const enabled=profile&&!fileConnector(slot.product)&&!brokers.has(slot.product)&&!field.disabled;
 field.readOnly=Boolean(enabled&&existing);
 installPicker(field.closest('label'),enabled?caption:null,
  button=>pickWizardObject(slot,'SINK',button,(kind,scope)=>{
   const value=targetNamespace(slot.product,kind,scope);
   return validObject(value)?[[field,value]]:null;
  },existing?null:'wizardTargetExistingOrCreate'));
}
function syncTargetMappingPickers(slot,profile){
 const f=$('create-form').elements;
 if(slot.key==='journal'){
  installTargetNamespacePicker(slot,f.journalNamespace,profile);
  const canCheck=['POSTGRESQL','POLARDB','OCEANBASE','GBASE_8C','GREENPLUM','CLOUDBERRY'].includes(slot.product)&&slot.definition&&bridge.can('ACCOUNT_ADMIN');
  installPicker(slot.group,canCheck?'connectionCheckJournal':null,()=>{
   if(f.journalNamespace.reportValidity())
    window.RivomeshConnectionReadiness?.open(slot.definition,'SINK',f.journalNamespace.value);
  },'data-wizard-check-journal');
  return;
 }
 const card=slot.key instanceof HTMLElement?slot.key:null;
 if(slot.key!=='destination'&&!card)return;
 if(slot.product==='MONGODB'){
  const match=/^mongodb(?:\+srv)?:\/\/[^/?#]+\/([^/?#]+)/i.exec(slot.definition?.endpoint||'');
  let database='';
  if(match)try{database=decodeURIComponent(match[1]);}catch{ /* Backend validates the saved URI. */ }
  for(const field of targetMappingFields(slot)){
   field.readOnly=Boolean(database);
   field.value=database;
   installPicker(field.closest('label'),null);
  }
 }else for(const field of targetMappingFields(slot))installTargetNamespacePicker(slot,field,profile,targetUsesExisting(slot));
 const receipt=card?card.querySelector('[data-field=metadataSchema]'):f.metadataSchema;
 installTargetNamespacePicker(slot,receipt,slot.product==='MONGODB'?null:profile);
}
function syncWizardChooser(slot){
 const role=slot.idField?'SINK':'SOURCE',profile=pickProfile(slot,role);
 const explorer=profile?.connectionExplorer;
 if(slot.key==='source')syncSourceCatalogPickers(slot,profile);
 if(slot.key==='source'&&relationalSourceCatalogs.has(explorer)){
  installPicker(slot.group,'explorerOpen',button=>pickSource(slot,button));
  return;
 }
 if(slot.key==='source'&&['LOCAL_KAFKA_TOPICS','LOCAL_REDIS_STREAMS','LOCAL_NATS_STREAMS'].includes(explorer)){
  const kafka=explorer==='LOCAL_KAFKA_TOPICS',f=$('create-form').elements;
  const input=kafka?f.kafkaSourceTopic:explorer==='LOCAL_NATS_STREAMS'?f.natsSourceStream:f.redisSourceStream;
  installPicker(slot.group,explorerCaptions[explorer],button=>pickWizardObject(slot,role,button,
   (kind,scope,item)=>kind===(kafka?'TOPIC':'STREAM')&&validObject(item.name)?[[input,item.name]]:null));
  return;
 }
 syncTargetMappingPickers(slot,profile);
 const field={LOCAL_KAFKA_TOPICS:'topic',LOCAL_REDIS_STREAMS:'stream'}[explorer];
 const target=slot.key==='destination'?$('primary-messaging'):slot.key instanceof HTMLElement?slot.key.querySelector('.messaging-settings'):null;
 if(field&&target){
  installPicker(slot.group,explorerCaptions[explorer],button=>pickWizardObject(slot,role,button,(kind,scope,item)=>{
   const input=target.querySelector('[data-field='+field+']');
   return kind===field.toUpperCase()&&input&&!input.disabled&&validObject(item.name)?[[input,item.name]]:null;
  }));
 }else installPicker(slot.group,null);
}
function syncWizardRouteChooser(row){
 const source=wizard?.slots.get('source');
 const card=row.closest('.target-settings');
 const target=wizard?.slots.get(card||'destination');
 const visible=!row.closest('.table-routes').classList.contains('hidden');
 const available=relationalSourceCatalogs.has(pickProfile(source,'SOURCE')?.connectionExplorer)&&visible;
 installPicker(row,available?'explorerOpen':null,button=>pickWizardObject(source,'SOURCE',button,
  (kind,scope,item)=>sourceSelection(source.product,kind,scope,item,row),'explorerRouteScope'));
 installPicker(row,visible&&pickProfile(target,'SINK')?'wizardChooseTargetTable':null,button=>
  pickWizardObject(target,'SINK',button,(kind,scope,item)=>{
   if(kind!=='TABLE'||!baseTable(item,target.product)||!validObject(scope.table))return null;
   const table=row.querySelector('[data-field=targetTable]'),namespace=row.querySelector('[data-field=targetNamespace]');
   const name=catalogNamespaces.has(target.product)?scope.catalog:scope.schema;
   return validObject(name)?[[namespace,name],[table,scope.table]]:null;
  },'wizardTargetExistingOrCreate'),'data-wizard-target-object-picker');
}
function syncWizardRouteChoosers(){
 for(const row of $('create-form').querySelectorAll('[data-table-route]'))syncWizardRouteChooser(row);
}
function destinationSlot(container,key,product,url,id){
 slot(container,key,product,'connectionTargetChoice',[url],definition=>{url.value=definition.endpoint;},id);
}
function wizardGaussSource(){return wizard?.gaussSource?.result;}
function gaussProvisionKey(){
 const f=$('create-form').elements,source=wizard?.slots.get('source')?.definition,probe=wizardGaussSource();
 return JSON.stringify([source?.id,source?.revision,probe?.topology,f.pgDatabase.value,f.gaussSourceProfile.value]);
}
function wizardGaussProvision(){
 const operation=wizard?.gaussProvision;
 return operation?.key===gaussProvisionKey()?operation:null;
}
async function provisionGaussSlot(){
 const state=wizard, source=state?.slots.get('source')?.definition, observed=wizardGaussSource();
 const f=$('create-form').elements;
 if(!source||!observed?.incremental||f.gaussSourceProfile.value==='SNAPSHOT'||observed.loading)return;
 const key=gaussProvisionKey();
 const operation=wizardGaussProvision()||{key,requestId:bridge.requestId()};
 if(operation.busy||operation.ready)return;
 operation.busy=true;
 operation.issue=null;
 operation.slot='rm_'+operation.requestId.slice(3);
 state.gaussProvision=operation;
 const update=()=>f.sourceType.form.dispatchEvent(new Event('wizard-gauss-provision'));
 update();
 try{
  const response=await bridge.api('/connections/'+encodeURIComponent(source.id)+'/gauss-replication-slot',{
   method:'POST',headers:{'Content-Type':'application/json'},
   body:JSON.stringify({expectedRevision:source.revision,requestId:operation.requestId,
    database:f.pgDatabase.value,topology:observed.topology,mode:f.gaussSourceProfile.value})
  });
  if(wizard!==state||wizardGaussProvision()!==operation)return;
  operation.issue=response.issue;
  if(response.csn||response.lsn){
   const probe=wizardGaussSource();
   probe.slots=[{name:response.slot,...(response.csn?{csn:response.csn}:{lsn:response.lsn})},
    ...(probe.slots||[]).filter(slot=>slot.name!==response.slot)];
   if(probe.slotProblems)delete probe.slotProblems[response.slot];
   operation.ready=true;
   f.gaussStartSlot.value=response.slot;
   f.gaussStartSlot.dispatchEvent(new Event('input'));
   f.gaussDedicatedSlot.checked=true;
  }else if(response.issue==='GAUSSDB_SLOT_CREATE_CANDIDATE_AVAILABLE')loadWizardGaussSource(true);
 }catch(error){
  if(wizard===state&&wizardGaussProvision()===operation)
   operation.issue=error.code||'GAUSSDB_SLOT_CREATE_UNCONFIRMED';
 }finally{
  operation.busy=false;
  if(wizard===state&&wizardGaussProvision()===operation)update();
 }
}
function loadWizardGaussSource(retry=false){
 const state=wizard,slot=state?.slots.get('source'),definition=slot?.definition,f=$('create-form').elements;
 if(slot?.product!=='GAUSSDB'||!definition){if(state)state.gaussSource=null;return;}
 const key=definition.id+'/'+definition.revision;
 if(state.gaussSource?.key===key&&!retry)return;
 if(state.gaussSource?.key!==key){
  f.gaussStartSlot.value='';f.gaussStartLsn.value='';f.gaussReplicationPort.value='';f.gaussDedicatedSlot.checked=false;
  state.gaussScope=null;
  f.gaussSourceProfile.value='SNAPSHOT';
 }
 const request={key,result:{loading:true}};
 state.gaussSource=request;
 const current=()=>wizard===state&&state.gaussSource===request&&state.slots.get('source')?.definition===definition;
 const update=()=>{if(current())$('create-form').dispatchEvent(new Event('wizard-gauss-probe'));};
 update();
 void bridge.api('/connections/'+encodeURIComponent(definition.id)+'/gauss-source-options',{
  method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({expectedRevision:definition.revision})
 }).then(result=>{
  if(!current())return;
  if(result.revision!==definition.revision){request.result={error:'CONNECTION_REVISION_CHANGED'};update();return;}
  request.result=result;
  if(!f.pgDatabase.value&&result.database)f.pgDatabase.value=result.database;
  if(!result.snapshot&&result.incremental&&f.gaussSourceProfile.value==='SNAPSHOT')f.gaussSourceProfile.value='INCREMENTAL';
  if(!f.gaussStartSlot.value&&result.slots?.length===1&&!result.moreSlots)f.gaussStartSlot.value=result.slots[0].name;
  renderWizardSourceVersion();
  syncWizardChooser(slot);
  update();
 }).catch(error=>{
  if(current()){request.result={error:error.code||'CONNECTION_PROBE_FAILED'};update();}
 });
}
function gaussBulkSource(){
 const f=$('create-form').elements;
 return f.sourceType.value==='GAUSSDB'&&(f.sourceScope.value==='DATABASE'
  ||f.sourceScope.value==='NAMESPACE'&&f.gaussSourceProfile.value!=='SNAPSHOT');
}
function gaussScopeKey(){
 const f=$('create-form').elements;
 return JSON.stringify([f.sourceScope.value,f.pgDatabase.value,f.sourceScope.value==='DATABASE'?'':f.pgSchemas.value]);
}
async function expandGaussScope(){
 const state=wizard,slot=state?.slots.get('source'),definition=slot?.definition,f=$('create-form').elements;
 if(!gaussBulkSource()||!slot||!wizardSelectionsValid('SOURCE'))return false;
 const key=gaussScopeKey();
 if(state.gaussScope?.key===key)return true;
 const request={key};
 state.gaussScope=request;
 const current=()=>wizard===state&&state.gaussScope===request&&slot.definition===definition
  &&key===gaussScopeKey()&&gaussBulkSource()&&$('create-dialog').open;
 const fetchPages=async kind=>{
  const entries=[],cursors=new Set();
  const params=new URLSearchParams({role:'SOURCE',catalog:f.pgDatabase.value.trim(),revision:definition.revision,limit:'50',businessOnly:'true'});
  if(kind)params.set('schema',kind);
  do{
   const page=await bridge.api('/connections/'+encodeURIComponent(definition.id)+'/browse?'+params);
   if(!current())return [];
   if(page.revision!==definition.revision||page.kind!==(kind?'TABLE':'SCHEMA'))throw new Error(t('gaussScopeEmpty'));
   entries.push(...page.items);
   if(!page.next)break;
   if(cursors.has(page.next))throw new Error(t('gaussScopePageInvalid'));
   cursors.add(page.next);params.set('after',page.next);
  }while(current());
  return entries;
 };
 try{
  const database=f.sourceScope.value==='DATABASE';
  const schemas=database?(await fetchPages(null)).map(item=>item.name):splitValues(f.pgSchemas,',');
  const tables=new Map();
  for(const schema of schemas){
   if(!current())return false;
   if(!validObject(schema)||schema.includes(','))throw new Error(t('gaussScopeInvalidNames'));
   const names=(await fetchPages(schema)).filter(baseTable).map(item=>item.name);
   if(names.length)tables.set(schema,names);
   else if(!database)throw new Error(t('gaussScopeEmpty')+' '+schema);
  }
  if(!current())return false;
  if(!tables.size)throw new Error(t('gaussScopeEmpty'));
  if(database)f.pgSchemas.value=[...tables.keys()].join(', ');
  request.tables=Object.fromEntries(tables);
  renderSourceScope();
  return true;
 }finally{if(state.gaussScope===request&&!request.tables)state.gaussScope=null;}
}
function changeWizardScope(){
 if(!wizard)return;
 const f=$('create-form').elements;
 if(wizard.gaussScope?.tables&&f.sourceScope.value!=='DATABASE'&&JSON.parse(wizard.gaussScope.key)[0]==='DATABASE')
  f.pgSchemas.value=f.sourceScope.value==='TABLES'?[...new Set(wizard.sourceTables.map(entry=>entry.scope.schema))].join(', '):'';
 wizard.gaussScope=null;
 syncWizard();
}
function checkWizardSource(){
 const slot=wizard?.slots.get('source');
 if(slot?.product==='GAUSSDB'&&slot.definition){
  if(wizardGaussSource()?.error)loadWizardGaussSource(true);
  window.RivomeshConnectionReadiness?.open(slot.definition,'SOURCE');
 }
}
function wizardSourceVersion(){
 const entry=wizard?.slots.get('source')?.definition;
 if(!versionedSources.has(entry?.product))return {};
 const test=entry.lastTest?.revision===entry.revision?entry.lastTest:null;
 return {expected:entry.roles?.SOURCE?.expectedVersion,observed:test?.serverVersion,
  observedAt:test?.observedAt,topology:test?.serverTopology};
}
function renderWizardSourceVersion(){
 const state=$('wizard-source-version');
 const source=wizard?.slots.get('source');
 $('wizard-check-gauss-source').disabled=source?.product!=='GAUSSDB'||!source.definition;
 state.hidden=!source?.definition||!versionedSources.has(source.product);
 const {expected,observed,observedAt}=wizardSourceVersion();
 state.textContent=[observed?t('connectionDetectedVersion')+' · '+observed:null,
  observedAt&&observed?new Date(observedAt).toLocaleString():null,
  expected?t('connectionExpectedVersion')+' · '+expected:null].filter(Boolean).join(' · ')||t('connectionVersionNotObserved');
}
function syncWizard(){
 if(!wizard)return;
 const form=$('create-form').elements,source=$('wizard-source-connections'),destination=$('wizard-target-connection');
 const product=form.sourceType.value;
 const sources={
  MYSQL:[form.sourceHost],
  POSTGRESQL:[form.pgUrl],OPENGAUSS:[form.pgUrl],GAUSSDB:[form.pgUrl],IBM_DB2:[form.pgUrl],KINGBASE:[form.pgUrl],DM:[form.pgUrl],SAP_HANA:[form.pgUrl],
  SQLSERVER:[form.sqlServerUrl],
  ORACLE:[form.oraclePdbUrl],
  KAFKA:[form.kafkaSourceBootstrap,
   form.kafkaSourceSecurity,form.kafkaSourceMechanism,form.kafkaSourceCa],
  REDIS_STREAMS:[form.redisSourceUrl],REDIS:[form.redisKeySourceUrl],
  PULSAR:[form.pulsarSourceUrl,form.pulsarSourceAdmin,form.pulsarSourceCluster,
   form.pulsarSourceListener,form.pulsarSourceCa],
  NATS_JETSTREAM:[form.natsSourceUrl,form.natsSourceExtra]
 };
 const setSource=(controls,definition)=>{
  const [address]=controls;
  if(product==='PULSAR'){
   const settings=definition.roles?.SOURCE?.pulsar;
   address.value=definition.endpoint;
   form.pulsarSourceAdmin.value=settings?.adminUrl||'';
   form.pulsarSourceCluster.value=settings?.cluster||'';
   form.pulsarSourceListener.value=settings?.listenerName||'';
   form.pulsarSourceCa.value=settings?.tlsTrustCertsFilePath||'';
   return;
  }
  if(product==='MYSQL'){
   try{
    const uri=new URL(definition.endpoint.slice(5));
    address.value=uri.hostname;form.sourcePort.value=uri.port||3306;
    const additional=definition.roles?.SOURCE?.mysqlGroup?.additionalMembers||[];
    form.mysqlTopology.value=additional.length?'GROUP_REPLICATION':'AUTO';
    form.mysqlGroupNodes.value=additional.length?[uri.hostname+':'+(uri.port||3306),...additional].join(', '):'';
   }catch{address.value='';}
  }else if(product==='KAFKA'){
   const settings=definition.roles?.SOURCE?.kafka;
   const endpoint=definition.endpoint.replace(/^kafka:\/\//,'');
   const broker=/(?:\]|[^:]):[0-9]+$/.test(endpoint)?endpoint:endpoint+':9092';
   address.value=[broker,...(settings?.additionalBootstrapServers||[])].join(', ');
   form.kafkaSourceSecurity.value=settings?.securityProtocol||'PLAINTEXT';
   form.kafkaSourceMechanism.value=settings?.saslMechanism||'PLAIN';
   form.kafkaSourceCa.value=settings?.tlsTrustCertsFilePath||'';
   form.kafkaSourceSecurity.onchange();
  }else address.value=definition.endpoint;
  if(product==='NATS_JETSTREAM')form.natsSourceExtra.value=(definition.roles?.SOURCE?.natsJetStream?.endpoints||[]).join(', ');
  if(product==='MYSQL')form.mysqlTopology.onchange();
 };
 const savedBroker=Object.hasOwn(savedBrokerProfiles,product);
 const controls=savedBroker?[]:isCatalogSnapshot(product)?[form.catalogSourceUrl]:sources[product]||sources.MYSQL;
 slot(source,'source',product,'connectionSourceChoice',product==='MYSQL'
  ?[...controls,form.sourcePort,form.mysqlTopology,form.mysqlGroupNodes]:controls,definition=>{if(!savedBroker)setSource(controls,definition);});
 if(product==='ORACLE'){
  const root=[form.oracleRootUrl];
  slot(source,'oracleRoot',product,'connectionOracleRootChoice',root,definition=>setSource(root,definition));
 }else removeWizardSlot('oracleRoot');
 destinationSlot(destination,'destination',form.targetType.value,form.targetUrl,form.targetId);
 const cards=[...$('extra-targets').querySelectorAll('.target-settings')];
 for(const card of cards){
  const input=field=>card.querySelector('[data-field='+field+']');
  destinationSlot(card.querySelector('.wizard-target-slot'),card,input('product').value,input('url'),input('id'));
 }
 const journal=$('wizard-journal-connection');
 if(form.journalMode.value==='EXTERNAL')slot(journal,'journal',form.journalProduct.value,
  'connectionJournalChoice',[form.journalUrl],definition=>{
   form.journalUrl.value=definition.endpoint;
   if(definition.product==='ORACLE')
    form.journalNamespace.value=(definition.roles?.SINK?.username||definition.username||'').toUpperCase();
  },form.journalNamespace);
 else{removeWizardSlot('journal');journal.classList.add('hidden');}
 for(const key of wizard.slots.keys())if(key instanceof HTMLElement&&!cards.includes(key))removeWizardSlot(key);
 renderSourceScope();
 renderWizardSourceVersion();
 loadWizardGaussSource();
 syncWizardRouteChoosers();
 window.RivomeshConnectionExplorer?.closeInvalidPicker();
}
function wizardSourceValid(check=false){
 const source=wizard?.slots.get('source'),root=wizard?.slots.get('oracleRoot');
 if(!source||!root)return true;
 const chosen=Boolean(source.definition||root.definition);
 const valid=!chosen||Boolean(source.definition&&root.definition&&source.definition.id!==root.definition.id);
 const select=source.label.querySelector('select');
 if(select){select.setCustomValidity(valid?'':t('connectionOraclePair'));if(check&&!valid)select.reportValidity();}
 return valid;
}
function wizardSelectionsValid(role){
 if(!wizard)return true;
 for(const slot of wizard.slots.values()){
  if((slot.idField?'SINK':'SOURCE')===role&&!slot.label.querySelector('select').reportValidity())return false;
 }
 if(role==='SOURCE'){
  if(!wizardSourceValid(true))return false;
  const source=wizard.slots.get('source');
  const fields=sourceCatalogFields(source?.product).filter(field=>field&&!field.closest('label').hidden);
  const empty=fields.find(field=>field.readOnly&&!field.value.trim());
  if(empty){
   const error=$('wizard-source-scope').hidden?'create-error':'wizard-source-scope-error';
   $(error).textContent=t('wizardSelectSourceScope');
   (empty.closest('label').querySelector('button:not(:disabled)')||empty).focus();
   return false;
  }
 }else{
  for(const slot of wizard.slots.values()){
   if(slot.key!=='destination'&&!(slot.key instanceof HTMLElement))continue;
   const empty=targetMappingFields(slot).find(field=>field.readOnly&&!field.value.trim());
   if(empty){
    $('create-error').textContent=t('wizardSelectTargetScope');
    (empty.closest('label').querySelector('button:not(:disabled)')||empty).focus();
    return false;
   }
  }
 }
 return true;
}
function wizardBinding(){
 if(!wizard)return null;
 const bindings={};
 for(const selected of wizard.slots.values()){
  if(!selected.definition||selected.idField&&!selected.idField.isConnected)continue;
  const reference={id:selected.definition.id,revision:selected.definition.revision,role:selected.idField?'SINK':'SOURCE'};
  if(selected.key==='journal')bindings.journal=reference;
  else if(selected.idField)(bindings.targets??={})[selected.idField.value.trim()]=reference;
  else bindings[selected.key]=reference;
 }
 return Object.keys(bindings).length?bindings:null;
}
function clear(){
 pageGeneration++;visible=false;pending=false;catalog=null;entries=[];next=null;error='';testing.clear();
 connectionAfter='';connectionPages=[];connectionFilters={};archivingConnections.clear();connectionFilterForm.reset();
 probeNodesVersion++;probeNodes=[];probeNode='';probeNodesNext=null;probeNodesBusy=false;probeNodesError='';
 closeEditor();closeStatusAccess();closeHistory();endWizard();window.RivomeshConnectionBatch?.close();window.RivomeshConnectionExplorer?.close();window.RivomeshConnectionReadiness?.close();
 window.RivomeshConnectionQueryWorkspace?.close();
 $('connection-list').replaceChildren();$('connection-message').textContent='';
}
window.RivomeshConnections={render,setVisible,clear,brandMark,decorateProduct,replacementFor,productLabel,productIcon,rabbitProtocol,rabbitProtocolLabel,openSourceRepair,
 messageConnector,jdbcConnector,analyticalConnector,fileConnector,providerProblem,providedFileProducts,providedTargetProducts,
 beginWizard,endWizard,syncWizard,syncWizardRouteChooser,wizardSourceVersion,checkWizardSource,wizardGaussSource,loadWizardGaussSource,
 wizardGaussProvision,provisionGaussSlot,expandGaussScope,changeWizardScope,renderSourceScope,wizardSelectedTables,wizardBinding,wizardSelectionsValid};
render();
})();
